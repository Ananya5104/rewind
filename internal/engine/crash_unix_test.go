//go:build unix

// Crash tests: workers run as separate processes and are killed with SIGKILL.
// ./scripts/test-go.sh runs them in a Linux container.

package engine_test

import (
	"context"
	"fmt"
	"syscall"
	"testing"
	"time"

	"rewind/internal/engine"
	"rewind/internal/testutil"
)

func crashTables(t *testing.T, d *testutil.DB) {
	t.Helper()
	if _, err := d.Pool.Exec(context.Background(), `
		CREATE TABLE step_executions (run_id text, step int, n int, PRIMARY KEY (run_id, step));
		CREATE TABLE side_effects (idempotency_key text PRIMARY KEY, run_id text, step int);`); err != nil {
		t.Fatal(err)
	}
}

// killAt starts a worker that pauses at `where`, waits until it is paused, and
// kills it with SIGKILL.
func killAt(t *testing.T, bin, url, where string) {
	t.Helper()
	p := testutil.StartProcess(t, bin, map[string]string{
		"DATABASE_URL": url, "PAUSE_AT": where, "LEASE_MS": "1000", "WORKER_NAME": "victim-" + where,
	})
	p.WaitLine(t, "PAUSED "+where, 30*time.Second)
	if err := syscall.Kill(p.Cmd.Process.Pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = p.Cmd.Wait()
}

func executions(t *testing.T, d *testutil.DB, runID string) (execs [6]int, effects [6]int) {
	t.Helper()
	ctx := context.Background()
	rows, err := d.Pool.Query(ctx, `SELECT step, n FROM step_executions WHERE run_id = $1`, runID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s, n int
		_ = rows.Scan(&s, &n)
		execs[s] = n
	}
	rows.Close()
	rows, err = d.Pool.Query(ctx, `SELECT step, count(*) FROM side_effects WHERE run_id = $1 GROUP BY step`, runID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s, n int
		_ = rows.Scan(&s, &n)
		effects[s] = n
	}
	rows.Close()
	return
}

// Done-when check for step 1: one run of a five-step workflow is killed with
// SIGKILL at every step boundary in turn (before step 1, after each step, and
// after step 5 before the run is marked complete): seven worker processes, six
// of them killed. The run still completes with the right result, and no
// finished step was ever executed a second time.
func TestFiveStepWorkflowKilledAtEveryBoundary(t *testing.T) {
	d := testutil.NewDB(t)
	crashTables(t, d)
	bin := testutil.BuildBinary(t, "internal/testprocs/wfworker")
	eng := engine.New(d.Pool)
	id, err := eng.Start(context.Background(), "five", map[string]string{"prefix": "go"}, engine.StartOptions{})
	if err != nil {
		t.Fatal(err)
	}

	for k := 0; k <= 5; k++ {
		killAt(t, bin, d.URL, fmt.Sprint(k))
		// The boundary is real: exactly steps 1..k have run, once each.
		execs, _ := executions(t, d, id)
		for s := 1; s <= 5; s++ {
			want := 0
			if s <= k {
				want = 1
			}
			if execs[s] != want {
				t.Fatalf("after kill at boundary %d: step %d ran %d times, want %d", k, s, execs[s], want)
			}
		}
	}

	// A healthy worker finishes the run after the last lease expires.
	testutil.StartProcess(t, bin, map[string]string{"DATABASE_URL": d.URL, "LEASE_MS": "1000", "WORKER_NAME": "finisher"})
	run := waitStatus(t, eng, id, engine.StatusCompleted, 30*time.Second)
	if string(run.Result) != `"go>1>2>3>4>5"` {
		t.Fatalf("result = %s", run.Result)
	}
	execs, effects := executions(t, d, id)
	for s := 1; s <= 5; s++ {
		if execs[s] != 1 || effects[s] != 1 {
			t.Errorf("step %d: executed %d times, %d side effects; want 1 and 1", s, execs[s], effects[s])
		}
	}
	evs, _ := eng.Store().History(context.Background(), id)
	if len(evs) != 7 { // started + 5 steps + completed
		t.Fatalf("history has %d events, want 7: %v", len(evs), eventTypes(t, eng, id))
	}
}

// The at-least-once gap, demonstrated: a worker is killed inside each step
// after the step's side effect happened but before its result was saved. The
// step then runs again (execution count 2), which no engine can prevent, but
// the side effect keyed by StepInfo.IdempotencyKey happens only once.
func TestCrashAfterSideEffectBeforeSaveReRunsStep(t *testing.T) {
	d := testutil.NewDB(t)
	crashTables(t, d)
	bin := testutil.BuildBinary(t, "internal/testprocs/wfworker")
	eng := engine.New(d.Pool)
	id, err := eng.Start(context.Background(), "five", map[string]string{"prefix": "go"}, engine.StartOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for k := 1; k <= 5; k++ {
		killAt(t, bin, d.URL, fmt.Sprintf("mid:%d", k))
	}
	testutil.StartProcess(t, bin, map[string]string{"DATABASE_URL": d.URL, "LEASE_MS": "1000", "WORKER_NAME": "finisher"})
	run := waitStatus(t, eng, id, engine.StatusCompleted, 30*time.Second)
	if string(run.Result) != `"go>1>2>3>4>5"` {
		t.Fatalf("result = %s", run.Result)
	}
	execs, effects := executions(t, d, id)
	for s := 1; s <= 5; s++ {
		if execs[s] != 2 {
			t.Errorf("step %d executed %d times, want 2 (once before the crash, once after)", s, execs[s])
		}
		if effects[s] != 1 {
			t.Errorf("step %d produced %d side effects, want 1 (deduplicated by idempotency key)", s, effects[s])
		}
	}
}
