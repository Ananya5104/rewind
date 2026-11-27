package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"rewind/internal/engine"
	"rewind/internal/testutil"
)

// runWorker starts an in-process worker and returns a func that stops it.
func runWorker(t *testing.T, eng *engine.Engine, wfs map[string]engine.WorkflowFunc) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	w := &engine.Worker{Engine: eng, Name: "test", Workflows: wfs, Concurrency: 4, Lease: 5 * time.Second, Poll: 20 * time.Millisecond}
	go func() { defer close(done); _ = w.Run(ctx) }()
	var once bool
	stop = func() {
		if once {
			return
		}
		once = true
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

func waitStatus(t *testing.T, eng *engine.Engine, id, status string, timeout time.Duration) engine.Run {
	t.Helper()
	var run engine.Run
	testutil.Eventually(t, timeout, "run "+id+" reaches "+status, func() (bool, error) {
		var err error
		run, err = eng.Store().GetRun(context.Background(), id)
		return run.Status == status, err
	})
	return run
}

func eventTypes(t *testing.T, eng *engine.Engine, id string) []string {
	t.Helper()
	evs, err := eng.Store().History(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range evs {
		s := string(e.Type)
		if e.Name != "" {
			s += ":" + e.Name
		}
		out = append(out, s)
	}
	return out
}

func TestWorkflowRunsToCompletion(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	wf := func(ctx *engine.Context, in json.RawMessage) (any, error) {
		var n int
		_ = json.Unmarshal(in, &n)
		a, err := engine.Step(ctx, "double", func(context.Context, engine.StepInfo) (int, error) { return n * 2, nil })
		if err != nil {
			return nil, err
		}
		b, err := engine.Step(ctx, "inc", func(context.Context, engine.StepInfo) (int, error) { return a + 1, nil })
		if err != nil {
			return nil, err
		}
		return map[string]int{"result": b}, nil
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"calc": wf})
	id, err := eng.Start(context.Background(), "calc", 20, engine.StartOptions{})
	if err != nil {
		t.Fatal(err)
	}
	run := waitStatus(t, eng, id, engine.StatusCompleted, 10*time.Second)
	if string(run.Result) != `{"result": 41}` {
		t.Fatalf("result = %s", run.Result)
	}
	got := strings.Join(eventTypes(t, eng, id), ",")
	want := "WorkflowStarted,StepCompleted:double,StepCompleted:inc,WorkflowCompleted"
	if got != want {
		t.Fatalf("history = %s\nwant      %s", got, want)
	}
}

func TestStartWithExistingIDIsRejected(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	ctx := context.Background()
	if _, err := eng.Start(ctx, "x", nil, engine.StartOptions{ID: "order-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Start(ctx, "x", nil, engine.StartOptions{ID: "order-1"}); !errors.Is(err, engine.ErrRunExists) {
		t.Fatalf("want ErrRunExists, got %v", err)
	}
}

func TestHistoryIsAppendOnly(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	id, _ := eng.Start(context.Background(), "x", nil, engine.StartOptions{})
	for _, sql := range []string{
		`UPDATE workflow_events SET type = 'X' WHERE run_id = $1`,
		`DELETE FROM workflow_events WHERE run_id = $1`,
	} {
		_, err := d.Pool.Exec(context.Background(), sql, id)
		if err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Fatalf("%s: want append-only error, got %v", sql, err)
		}
	}
}

// Failed attempts are written to history and the retry waits durably: between
// attempts the run's task is released (pending), not held by a sleeping worker.
func TestStepRetriesAreDurable(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	var calls atomic.Int32
	var attempts []int
	wf := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		return engine.Step(ctx, "flaky", func(_ context.Context, info engine.StepInfo) (string, error) {
			attempts = append(attempts, info.Attempt)
			if calls.Add(1) < 3 {
				return "", errors.New("temporarily unavailable")
			}
			return "ok", nil
		}, engine.WithRetry(engine.RetryPolicy{MaxAttempts: 5, InitialInterval: 300 * time.Millisecond, BackoffCoefficient: 2}))
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"flaky": wf})
	id, _ := eng.Start(context.Background(), "flaky", nil, engine.StartOptions{})

	// After the first failure, the task sits in the queue until the retry time.
	testutil.Eventually(t, 5*time.Second, "first failure recorded", func() (bool, error) {
		return calls.Load() >= 1, nil
	})
	testutil.Eventually(t, 2*time.Second, "task released during backoff", func() (bool, error) {
		var status string
		err := d.Pool.QueryRow(context.Background(), `SELECT status FROM jobs WHERE key = 'run:' || $1`, id).Scan(&status)
		return status == "pending", err
	})

	run := waitStatus(t, eng, id, engine.StatusCompleted, 10*time.Second)
	if string(run.Result) != `"ok"` || calls.Load() != 3 {
		t.Fatalf("result=%s calls=%d", run.Result, calls.Load())
	}
	if len(attempts) != 3 || attempts[0] != 1 || attempts[2] != 3 {
		t.Fatalf("attempt numbers seen by the step: %v", attempts)
	}
	got := strings.Join(eventTypes(t, eng, id), ",")
	want := "WorkflowStarted,StepFailed:flaky,StepFailed:flaky,StepCompleted:flaky,WorkflowCompleted"
	if got != want {
		t.Fatalf("history = %s", got)
	}
	// Backoff doubled: second retry waited ~600ms after the second failure.
	evs, _ := eng.Store().History(context.Background(), id)
	var p1, p2 engine.StepFailedPayload
	_ = json.Unmarshal(evs[1].Payload, &p1)
	_ = json.Unmarshal(evs[2].Payload, &p2)
	if gap := evs[3].CreatedAt.Sub(evs[2].CreatedAt); gap < 600*time.Millisecond {
		t.Fatalf("second retry ran %v after the failure, want >= 600ms", gap)
	}
	if p1.Final || p2.Final || p1.NextRetryAt == nil {
		t.Fatalf("unexpected failure payloads: %+v %+v", p1, p2)
	}
}

func TestStepExhaustingRetriesFailsTheWorkflow(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	var calls atomic.Int32
	wf := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		_, err := engine.Step(ctx, "charge", func(context.Context, engine.StepInfo) (int, error) {
			calls.Add(1)
			return 0, errors.New("card declined")
		}, engine.WithRetry(engine.RetryPolicy{MaxAttempts: 2, InitialInterval: 50 * time.Millisecond}))
		return nil, err
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"pay": wf})
	id, _ := eng.Start(context.Background(), "pay", nil, engine.StartOptions{})
	run := waitStatus(t, eng, id, engine.StatusFailed, 10*time.Second)
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", calls.Load())
	}
	if !strings.Contains(run.Error, `step "charge" failed after 2 attempt(s): card declined`) {
		t.Fatalf("error = %q", run.Error)
	}
}

func TestNonRetryableErrorFailsImmediately(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	var calls atomic.Int32
	wf := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		_, err := engine.Step(ctx, "validate", func(context.Context, engine.StepInfo) (int, error) {
			calls.Add(1)
			return 0, engine.NonRetryable(errors.New("invalid address"))
		}, engine.WithRetry(engine.RetryPolicy{MaxAttempts: 10, InitialInterval: 50 * time.Millisecond}))
		return nil, err
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"v": wf})
	id, _ := eng.Start(context.Background(), "v", nil, engine.StartOptions{})
	waitStatus(t, eng, id, engine.StatusFailed, 10*time.Second)
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", calls.Load())
	}
}

func TestStepPanicIsTreatedAsAFailedAttempt(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	var calls atomic.Int32
	wf := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		return engine.Step(ctx, "risky", func(context.Context, engine.StepInfo) (int, error) {
			if calls.Add(1) == 1 {
				panic("nil map")
			}
			return 7, nil
		}, engine.WithRetry(engine.RetryPolicy{MaxAttempts: 3, InitialInterval: 50 * time.Millisecond}))
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"p": wf})
	id, _ := eng.Start(context.Background(), "p", nil, engine.StartOptions{})
	run := waitStatus(t, eng, id, engine.StatusCompleted, 10*time.Second)
	if string(run.Result) != "7" {
		t.Fatalf("result = %s", run.Result)
	}
}

// A panic in workflow code (outside steps) is a bug, not a workflow decision:
// the task is retried and history is not touched.
func TestWorkflowCodePanicRetriesTheTask(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	var calls atomic.Int32
	wf := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		if calls.Add(1) == 1 {
			panic("bug in workflow code")
		}
		return "fine", nil
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"p": wf})
	id, _ := eng.Start(context.Background(), "p", nil, engine.StartOptions{})
	waitStatus(t, eng, id, engine.StatusCompleted, 10*time.Second)
	got := strings.Join(eventTypes(t, eng, id), ",")
	if got != "WorkflowStarted,WorkflowCompleted" {
		t.Fatalf("history = %s", got)
	}
}

// A durable timer: the fire time is in history and the task is parked in the
// queue until then. Stopping every worker during the sleep and starting a new
// one does not reset or lose the timer.
func TestDurableTimerSurvivesWorkerRestart(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	var before, after atomic.Int32
	wf := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		if _, err := engine.Step(ctx, "before", func(context.Context, engine.StepInfo) (int, error) {
			return int(before.Add(1)), nil
		}); err != nil {
			return nil, err
		}
		if err := engine.Sleep(ctx, "cooldown", 1500*time.Millisecond); err != nil {
			return nil, err
		}
		return engine.Step(ctx, "after", func(context.Context, engine.StepInfo) (int, error) {
			return int(after.Add(1)), nil
		})
	}
	wfs := map[string]engine.WorkflowFunc{"t": wf}
	stop := runWorker(t, eng, wfs)
	id, _ := eng.Start(context.Background(), "t", nil, engine.StartOptions{})

	testutil.Eventually(t, 5*time.Second, "timer started", func() (bool, error) {
		return strings.Contains(strings.Join(eventTypes(t, eng, id), ","), "TimerStarted"), nil
	})
	stop() // no worker exists during part of the sleep

	evs, _ := eng.Store().History(context.Background(), id)
	var tp engine.TimerStartedPayload
	_ = json.Unmarshal(evs[len(evs)-1].Payload, &tp)
	var runAt time.Time
	var status string
	if err := d.Pool.QueryRow(context.Background(), `SELECT status, run_at FROM jobs WHERE key = 'run:' || $1`, id).Scan(&status, &runAt); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || !runAt.Equal(tp.FireAt) {
		t.Fatalf("task should be parked until %v, got status=%s run_at=%v", tp.FireAt, status, runAt)
	}

	runWorker(t, eng, wfs)
	run := waitStatus(t, eng, id, engine.StatusCompleted, 10*time.Second)
	if before.Load() != 1 || after.Load() != 1 {
		t.Fatalf("before ran %d times, after ran %d times", before.Load(), after.Load())
	}
	if run.CompletedAt.Before(tp.FireAt) {
		t.Fatalf("completed at %v, before the timer fire time %v", run.CompletedAt, tp.FireAt)
	}
	got := strings.Join(eventTypes(t, eng, id), ",")
	want := "WorkflowStarted,StepCompleted:before,TimerStarted:cooldown,TimerFired:cooldown,StepCompleted:after,WorkflowCompleted"
	if got != want {
		t.Fatalf("history = %s", got)
	}
}
