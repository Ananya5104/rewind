package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"rewind/internal/engine"
	"rewind/internal/queue"
	"rewind/internal/testutil"
)

func runWorkerLease(t *testing.T, eng *engine.Engine, lease time.Duration, wfs map[string]engine.WorkflowFunc) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	w := &engine.Worker{Engine: eng, Name: "test", Workflows: wfs, Concurrency: 4, Lease: lease, Poll: 20 * time.Millisecond}
	go func() { defer close(done); _ = w.Run(ctx) }()
	stopped := false
	stop = func() {
		if !stopped {
			stopped = true
			cancel()
			<-done
		}
	}
	t.Cleanup(stop)
	return stop
}

// --- Fencing ---------------------------------------------------------------

// A writer whose lease was taken over cannot append, even when no newer event
// exists yet (so the (run_id, seq) primary key alone would not stop it).
func TestFencingRejectsAppendWithStaleLease(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	id, _ := eng.Start(ctx, "x", nil, engine.StartOptions{})
	q := queue.New(d.Pool, queue.DefaultBackoff)

	stale, err := q.Claim(ctx, "default", "A", 200*time.Millisecond, 1)
	if err != nil || len(stale) != 1 {
		t.Fatalf("claim A: %v %v", stale, err)
	}
	var fresh []queue.Job
	testutil.Eventually(t, 3*time.Second, "B takes over", func() (bool, error) {
		fresh, err = q.Claim(ctx, "default", "B", time.Minute, 1)
		return len(fresh) == 1, err
	})

	ev := &engine.Event{Seq: 2, Type: engine.EventStepCompleted, CommandID: new(int), Name: "s", Payload: json.RawMessage(`{"output":1}`)}
	if err := eng.Store().Append(ctx, id, stale[0], ev); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale append: want ErrLeaseLost, got %v", err)
	}
	if evs, _ := eng.Store().History(ctx, id); len(evs) != 1 {
		t.Fatalf("stale write landed: %d events", len(evs))
	}
	if err := eng.Store().Append(ctx, id, fresh[0], ev); err != nil {
		t.Fatalf("current lease holder append: %v", err)
	}
}

// --- Heartbeats --------------------------------------------------------------

// A step that runs 4x longer than the lease keeps its lease through heartbeats:
// a second worker never takes the run over and the step runs exactly once.
func TestHeartbeatKeepsLeaseDuringLongStep(t *testing.T) {
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	var calls atomic.Int32
	wf := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		return engine.Step(ctx, "long", func(context.Context, engine.StepInfo) (int, error) {
			calls.Add(1)
			time.Sleep(2400 * time.Millisecond)
			return 1, nil
		})
	}
	wfs := map[string]engine.WorkflowFunc{"long": wf}
	runWorkerLease(t, eng, 600*time.Millisecond, wfs)
	runWorkerLease(t, eng, 600*time.Millisecond, wfs)
	id, _ := eng.Start(context.Background(), "long", nil, engine.StartOptions{})
	waitStatus(t, eng, id, engine.StatusCompleted, 15*time.Second)
	if calls.Load() != 1 {
		t.Fatalf("step ran %d times, want 1", calls.Load())
	}
	evs, _ := eng.Store().History(context.Background(), id)
	if *evs[1].LeaseToken != *evs[2].LeaseToken {
		t.Fatalf("run changed hands during the step: tokens %d then %d", *evs[1].LeaseToken, *evs[2].LeaseToken)
	}
}

// --- Nondeterminism ----------------------------------------------------------

type counters struct{ a, b, c, other atomic.Int32 }

func countStep(ctx *engine.Context, name string, n *atomic.Int32) (string, error) {
	return engine.Step(ctx, name, func(context.Context, engine.StepInfo) (string, error) {
		n.Add(1)
		return name, nil
	})
}

// v1: step a, step b, wait for signal "go", step c.
func v1(cs *counters) engine.WorkflowFunc {
	return func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		if _, err := countStep(ctx, "a", &cs.a); err != nil {
			return nil, err
		}
		if _, err := countStep(ctx, "b", &cs.b); err != nil {
			return nil, err
		}
		if _, err := engine.WaitSignal(ctx, "go"); err != nil {
			return nil, err
		}
		return countStep(ctx, "c", &cs.c)
	}
}

func TestChangedWorkflowCodeIsDetectedWithoutCorruptingHistory(t *testing.T) {
	cases := []struct {
		name    string
		v2      func(cs *counters) engine.WorkflowFunc
		message string
	}{
		{"renamed step", func(cs *counters) engine.WorkflowFunc {
			return func(ctx *engine.Context, _ json.RawMessage) (any, error) {
				if _, err := countStep(ctx, "a", &cs.a); err != nil {
					return nil, err
				}
				return countStep(ctx, "b-renamed", &cs.other)
			}
		}, `at command 1: history has step "b" but the workflow code now calls step "b-renamed"`},
		{"step replaced by sleep", func(cs *counters) engine.WorkflowFunc {
			return func(ctx *engine.Context, _ json.RawMessage) (any, error) {
				if _, err := countStep(ctx, "a", &cs.a); err != nil {
					return nil, err
				}
				return nil, engine.Sleep(ctx, "b", time.Millisecond)
			}
		}, `history has step "b" but the workflow code now calls sleep "b"`},
		{"step inserted", func(cs *counters) engine.WorkflowFunc {
			return func(ctx *engine.Context, _ json.RawMessage) (any, error) {
				if _, err := countStep(ctx, "new", &cs.other); err != nil {
					return nil, err
				}
				return countStep(ctx, "a", &cs.a)
			}
		}, `at command 0: history has step "a" but the workflow code now calls step "new"`},
		{"steps removed", func(cs *counters) engine.WorkflowFunc {
			return func(ctx *engine.Context, _ json.RawMessage) (any, error) {
				return countStep(ctx, "a", &cs.a)
			}
		}, `at command 1: history has step "b" but the workflow code now calls return`},
		{"error swallowed by workflow code", func(cs *counters) engine.WorkflowFunc {
			return func(ctx *engine.Context, _ json.RawMessage) (any, error) {
				_, _ = countStep(ctx, "a", &cs.a)
				_, _ = countStep(ctx, "zzz", &cs.other) // mismatch, error ignored
				_, _ = countStep(ctx, "c", &cs.c)       // must not execute or write
				return "done", nil
			}
		}, `history has step "b" but the workflow code now calls step "zzz"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			d := testutil.NewDB(t)
			eng := engine.New(d.Pool)
			cs := &counters{}

			stop := runWorker(t, eng, map[string]engine.WorkflowFunc{"order": v1(cs)})
			id, _ := eng.Start(ctx, "order", nil, engine.StartOptions{})
			testutil.Eventually(t, 10*time.Second, "v1 parked waiting for the signal", func() (bool, error) {
				var runAt time.Time
				err := d.Pool.QueryRow(ctx, `SELECT run_at FROM jobs WHERE key = 'run:' || $1 AND status = 'pending'`, id).Scan(&runAt)
				return err == nil && runAt.Year() > 2900, nil
			})
			stop()
			before, _ := eng.Store().History(ctx, id)

			// Deploy v2 while the run is in flight, and wake the run.
			stop2 := runWorker(t, eng, map[string]engine.WorkflowFunc{"order": tc.v2(cs)})
			if err := eng.Signal(ctx, id, "go", nil); err != nil {
				t.Fatal(err)
			}
			run := engine.Run{}
			testutil.Eventually(t, 10*time.Second, "nondeterminism reported on the run", func() (bool, error) {
				var err error
				run, err = eng.Store().GetRun(ctx, id)
				return strings.Contains(run.Error, "nondeterminism"), err
			})
			stop2()
			if !strings.Contains(run.Error, tc.message) {
				t.Fatalf("error message:\n  %s\nshould contain:\n  %s", run.Error, tc.message)
			}
			if run.Status != engine.StatusRunning {
				t.Fatalf("status = %s; a code mismatch must not end the run", run.Status)
			}
			after, _ := eng.Store().History(ctx, id)
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("history changed:\nbefore %d events\nafter  %d events", len(before), len(after))
			}
			if cs.other.Load() != 0 || cs.c.Load() != 0 {
				t.Fatalf("v2 executed new steps: other=%d c=%d", cs.other.Load(), cs.c.Load())
			}

			// Rolling back to v1 lets the run finish normally.
			runWorker(t, eng, map[string]engine.WorkflowFunc{"order": v1(cs)})
			run = waitStatus(t, eng, id, engine.StatusCompleted, 15*time.Second)
			if string(run.Result) != `"c"` || cs.a.Load() != 1 || cs.b.Load() != 1 || cs.c.Load() != 1 {
				t.Fatalf("after rollback: result=%s a=%d b=%d c=%d", run.Result, cs.a.Load(), cs.b.Load(), cs.c.Load())
			}
		})
	}
}

// --- Signals -----------------------------------------------------------------

func TestSignalWakesWaitingWorkflow(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	wf := func(c *engine.Context, _ json.RawMessage) (any, error) {
		v, err := engine.WaitSignal(c, "approve")
		if err != nil {
			return nil, err
		}
		var a struct{ By string }
		_ = json.Unmarshal(v, &a)
		return "approved by " + a.By, nil
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"approval": wf})
	id, _ := eng.Start(ctx, "approval", nil, engine.StartOptions{})
	testutil.Eventually(t, 5*time.Second, "run waiting", func() (bool, error) {
		var status string
		err := d.Pool.QueryRow(ctx, `SELECT status FROM jobs WHERE key = 'run:' || $1`, id).Scan(&status)
		return status == "pending", err
	})
	time.Sleep(200 * time.Millisecond) // waiting really means waiting
	if run, _ := eng.Store().GetRun(ctx, id); run.Status != engine.StatusRunning {
		t.Fatalf("status = %s before the signal", run.Status)
	}
	if err := eng.Signal(ctx, id, "approve", map[string]string{"By": "alice"}); err != nil {
		t.Fatal(err)
	}
	run := waitStatus(t, eng, id, engine.StatusCompleted, 5*time.Second)
	if string(run.Result) != `"approved by alice"` {
		t.Fatalf("result = %s", run.Result)
	}
	if got := strings.Join(eventTypes(t, eng, id), ","); got != "WorkflowStarted,SignalReceived:approve,WorkflowCompleted" {
		t.Fatalf("history = %s", got)
	}
}

func TestSignalsSentEarlyAreBufferedAndDeliveredInOrder(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	wf := func(c *engine.Context, _ json.RawMessage) (any, error) {
		var got []int
		for i := 0; i < 3; i++ {
			v, err := engine.WaitSignal(c, "item")
			if err != nil {
				return nil, err
			}
			var n int
			_ = json.Unmarshal(v, &n)
			got = append(got, n)
		}
		return got, nil
	}
	id, _ := eng.Start(ctx, "collect", nil, engine.StartOptions{})
	for _, n := range []int{10, 20, 30} {
		if err := eng.Signal(ctx, id, "item", n); err != nil {
			t.Fatal(err)
		}
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"collect": wf})
	run := waitStatus(t, eng, id, engine.StatusCompleted, 5*time.Second)
	if string(run.Result) != `[10, 20, 30]` {
		t.Fatalf("result = %s", run.Result)
	}
	var undelivered int
	_ = d.Pool.QueryRow(ctx, `SELECT count(*) FROM workflow_signals WHERE consumed_seq IS NULL`).Scan(&undelivered)
	if undelivered != 0 {
		t.Fatalf("%d signals not marked delivered", undelivered)
	}
}

func TestSignalToFinishedOrUnknownRun(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	runWorker(t, eng, map[string]engine.WorkflowFunc{"noop": func(*engine.Context, json.RawMessage) (any, error) { return 1, nil }})
	id, _ := eng.Start(ctx, "noop", nil, engine.StartOptions{})
	waitStatus(t, eng, id, engine.StatusCompleted, 5*time.Second)
	if err := eng.Signal(ctx, id, "x", nil); !errors.Is(err, engine.ErrRunFinished) {
		t.Fatalf("finished run: %v", err)
	}
	if err := eng.Signal(ctx, "nope", "x", nil); !errors.Is(err, engine.ErrRunNotFound) {
		t.Fatalf("unknown run: %v", err)
	}
	if err := eng.Cancel(ctx, id, "late"); !errors.Is(err, engine.ErrRunFinished) {
		t.Fatalf("cancel finished run: %v", err)
	}
}

// A signal that arrives while the run's task is executing sets the wake flag,
// so when the task parks itself it is rescheduled for now, not for later.
func TestWakeWhileRunningReschedulesImmediately(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	q := queue.New(d.Pool, queue.DefaultBackoff)
	if _, err := queue.EnqueueKeyed(ctx, d.Pool, "q", "k1", nil, queue.EnqueueOptions{}); err != nil {
		t.Fatal(err)
	}
	jobs, _ := q.Claim(ctx, "q", "w", time.Minute, 1)
	if err := queue.WakeKeyed(ctx, d.Pool, "k1"); err != nil { // arrives mid-task
		t.Fatal(err)
	}
	if err := queue.RescheduleWith(ctx, d.Pool, jobs[0], time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	again, _ := q.Claim(ctx, "q", "w", time.Minute, 1)
	if len(again) != 1 {
		t.Fatal("woken job was parked for an hour instead of running now")
	}
	// Without a wake, the reschedule time is honoured.
	if err := queue.RescheduleWith(ctx, d.Pool, again[0], time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if none, _ := q.Claim(ctx, "q", "w", time.Minute, 1); len(none) != 0 {
		t.Fatal("job ran before its wake time")
	}
}

// --- Cancellation ------------------------------------------------------------

func TestCancelWaitingRun(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	wf := func(c *engine.Context, _ json.RawMessage) (any, error) {
		_, err := engine.WaitSignal(c, "never")
		return nil, err
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"w": wf})
	id, _ := eng.Start(ctx, "w", nil, engine.StartOptions{})
	testutil.Eventually(t, 5*time.Second, "run waiting", func() (bool, error) {
		var status string
		err := d.Pool.QueryRow(ctx, `SELECT status FROM jobs WHERE key = 'run:' || $1`, id).Scan(&status)
		return status == "pending", err
	})
	if err := eng.Cancel(ctx, id, "customer changed their mind"); err != nil {
		t.Fatal(err)
	}
	run := waitStatus(t, eng, id, engine.StatusCancelled, 5*time.Second)
	if run.Error != "cancelled: customer changed their mind" {
		t.Fatalf("error = %q", run.Error)
	}
	evs, _ := eng.Store().History(ctx, id)
	last := evs[len(evs)-1]
	if last.Type != engine.EventWorkflowCancelled || !strings.Contains(string(last.Payload), "changed their mind") {
		t.Fatalf("last event = %s %s", last.Type, last.Payload)
	}
}

// Cancelling a run while a long step runs cancels the step's context (via the
// heartbeat), and the interrupted attempt is not recorded as a step failure.
func TestCancelInterruptsRunningStep(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	started := make(chan struct{})
	var sawCancel atomic.Bool
	wf := func(c *engine.Context, _ json.RawMessage) (any, error) {
		return engine.Step(c, "forever", func(sctx context.Context, _ engine.StepInfo) (int, error) {
			close(started)
			<-sctx.Done()
			sawCancel.Store(true)
			return 0, sctx.Err()
		})
	}
	runWorkerLease(t, eng, 600*time.Millisecond, map[string]engine.WorkflowFunc{"w": wf})
	id, _ := eng.Start(ctx, "w", nil, engine.StartOptions{})
	<-started
	t0 := time.Now()
	if err := eng.Cancel(ctx, id, "stop"); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, eng, id, engine.StatusCancelled, 5*time.Second)
	if !sawCancel.Load() {
		t.Fatal("step context was not cancelled")
	}
	if el := time.Since(t0); el > 2*time.Second {
		t.Fatalf("cancellation took %v", el)
	}
	if got := strings.Join(eventTypes(t, eng, id), ","); got != "WorkflowStarted,WorkflowCancelled" {
		t.Fatalf("history = %s", got)
	}
}
