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

// Done-when check for step 2: worker A is frozen with SIGSTOP in the middle of
// step 3. Its lease expires and worker B takes the run over and is itself
// inside step 3 (it has not saved it yet) when A is resumed with SIGCONT. A's
// step finishes and A tries to save it as event #4. Nothing newer than #3
// exists, so the (run_id, seq) key alone would accept A's write. The fencing
// check rejects it because A's lease token is no longer current. B then
// finishes the run, and every event after #3 carries B's token.
func TestFrozenWorkerStaleWriteIsRejected(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	crashTables(t, d)
	bin := testutil.BuildBinary(t, "internal/testprocs/wfworker")
	eng := engine.New(d.Pool)
	id, err := eng.Start(ctx, "five", map[string]string{"prefix": "go"}, engine.StartOptions{})
	if err != nil {
		t.Fatal(err)
	}

	a := testutil.StartProcess(t, bin, map[string]string{
		"DATABASE_URL": d.URL, "LEASE_MS": "1000", "WORKER_NAME": "A", "HOLD_AT": "mid:3", "HOLD_MS": "1500",
	})
	a.WaitLine(t, "AT mid:3", 30*time.Second)
	if err := syscall.Kill(a.Cmd.Process.Pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	var tokenA int64
	_ = d.Pool.QueryRow(ctx, `SELECT lease_token FROM jobs WHERE key = 'run:' || $1`, id).Scan(&tokenA)

	b := testutil.StartProcess(t, bin, map[string]string{
		"DATABASE_URL": d.URL, "LEASE_MS": "1000", "WORKER_NAME": "B", "HOLD_AT": "mid:3", "HOLD_MS": "5000",
	})
	b.WaitLine(t, "AT mid:3", 30*time.Second) // B owns the run and is inside step 3
	var tokenB int64
	_ = d.Pool.QueryRow(ctx, `SELECT lease_token FROM jobs WHERE key = 'run:' || $1`, id).Scan(&tokenB)
	if tokenB <= tokenA {
		t.Fatalf("B did not take over: tokens A=%d B=%d", tokenA, tokenB)
	}

	if err := syscall.Kill(a.Cmd.Process.Pid, syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	line := a.WaitContains(t, 15*time.Second, "lost ownership of run", "lease lost")
	var maxSeq int
	_ = d.Pool.QueryRow(ctx, `SELECT max(seq) FROM workflow_events WHERE run_id = $1`, id).Scan(&maxSeq)
	if maxSeq != 3 {
		t.Fatalf("when A's write was rejected, history had %d events; the test needs B not to have "+
			"written #4 yet so that only fencing (not the primary key) could reject A", maxSeq)
	}
	t.Logf("A after SIGCONT: %s", line)

	run := waitStatus(t, eng, id, engine.StatusCompleted, 30*time.Second)
	if string(run.Result) != `"go>1>2>3>4>5"` {
		t.Fatalf("result = %s", run.Result)
	}
	evs, _ := eng.Store().History(ctx, id)
	if len(evs) != 7 {
		t.Fatalf("history has %d events, want 7", len(evs))
	}
	for _, e := range evs[3:] {
		if e.LeaseToken == nil || *e.LeaseToken != tokenB {
			t.Errorf("event #%d %s written with token %v, want B's token %d", e.Seq, e.Type, e.LeaseToken, tokenB)
		}
	}
}
