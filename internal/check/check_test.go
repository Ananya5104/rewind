package check_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"rewind/internal/check"
	"rewind/internal/testutil"
)

// These tests feed the checker hand-made histories and ledgers, to show that
// each kind of violation is actually detected (a checker that never fails
// proves nothing).

type ev struct {
	typ   string
	cmd   int // -1: none
	name  string
	token int64
}

func insertRun(t *testing.T, d *testutil.DB, id, status, result string, evs []ev) {
	t.Helper()
	ctx := context.Background()
	var res any
	if result != "" {
		res = result
	}
	if _, err := d.Pool.Exec(ctx, `INSERT INTO workflow_runs (id, workflow_type, task_queue, input, status, result)
		VALUES ($1, 'chaos', 'default', '{}', $2, $3)`, id, status, res); err != nil {
		t.Fatal(err)
	}
	for i, e := range evs {
		var cmd any
		if e.cmd >= 0 {
			cmd = e.cmd
		}
		var tok any
		if e.token > 0 {
			tok = e.token
		}
		if _, err := d.Pool.Exec(ctx, `INSERT INTO workflow_events (run_id, seq, type, command_id, name, lease_token)
			VALUES ($1, $2, $3, $4, nullif($5, ''), $6)`, id, i+1, e.typ, cmd, e.name, tok); err != nil {
			t.Fatal(err)
		}
	}
}

func goodHistory() []ev {
	return []ev{
		{"WorkflowStarted", -1, "", 0},
		{"StepCompleted", 0, "s1", 10},
		{"SignalReceived", 1, "go", 10},
		{"StepCompleted", 2, "s2", 12},
		{"WorkflowCompleted", -1, "", 12},
	}
}

func expect(id string) check.Expectation {
	return check.Expectation{RunID: id, Result: json.RawMessage(`"ok"`), Steps: []string{"s1", "s2"}, Signals: 1}
}

func run(t *testing.T, d *testutil.DB, exps []check.Expectation, execs []check.Execution) check.Report {
	t.Helper()
	r, err := check.Check(context.Background(), d.Pool, exps, execs)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestCleanRunPasses(t *testing.T) {
	d := testutil.NewDB(t)
	insertRun(t, d, "a", "completed", `"ok"`, goodHistory())
	r := run(t, d, []check.Expectation{expect("a")}, []check.Execution{
		{RunID: "a", Step: "s1", LeaseToken: 10},
		{RunID: "a", Step: "s2", LeaseToken: 11}, // crashed after the side effect: allowed
		{RunID: "a", Step: "s2", LeaseToken: 12},
	})
	if !r.OK() {
		t.Fatalf("clean run flagged: %+v", r)
	}
	if r.AllowedReExecs != 1 || r.RunsCompleted != 1 || r.StepsChecked != 2 {
		t.Fatalf("counts: %+v", r)
	}
}

func TestFinishedStepReRunIsDetected(t *testing.T) {
	d := testutil.NewDB(t)
	insertRun(t, d, "a", "completed", `"ok"`, goodHistory())
	r := run(t, d, []check.Expectation{expect("a")}, []check.Execution{
		{RunID: "a", Step: "s1", LeaseToken: 10},
		{RunID: "a", Step: "s1", LeaseToken: 12}, // s1 ran again by a later owner
		{RunID: "a", Step: "s2", LeaseToken: 12},
	})
	if len(r.FinishedStepReRun) != 1 || !strings.Contains(r.FinishedStepReRun[0], "after it was completed under token 10") {
		t.Fatalf("re-run not detected: %+v", r.FinishedStepReRun)
	}
}

func TestDoubleExecutionUnderSameTokenIsDetected(t *testing.T) {
	d := testutil.NewDB(t)
	insertRun(t, d, "a", "completed", `"ok"`, goodHistory())
	r := run(t, d, []check.Expectation{expect("a")}, []check.Execution{
		{RunID: "a", Step: "s1", LeaseToken: 10}, {RunID: "a", Step: "s1", LeaseToken: 10},
		{RunID: "a", Step: "s2", LeaseToken: 12},
	})
	if len(r.FinishedStepReRun) != 1 {
		t.Fatalf("not detected: %+v", r)
	}
}

func TestLostAndUnfinishedRunsAreDetected(t *testing.T) {
	d := testutil.NewDB(t)
	insertRun(t, d, "stuck", "running", "", goodHistory()[:2])
	r := run(t, d, []check.Expectation{expect("missing"), expect("stuck")}, nil)
	if len(r.Lost) != 2 {
		t.Fatalf("lost = %v", r.Lost)
	}
}

func TestWrongResultIsDetected(t *testing.T) {
	d := testutil.NewDB(t)
	insertRun(t, d, "a", "completed", `"not ok"`, goodHistory())
	r := run(t, d, []check.Expectation{expect("a")}, []check.Execution{{RunID: "a", Step: "s1", LeaseToken: 10}, {RunID: "a", Step: "s2", LeaseToken: 12}})
	if len(r.WrongResult) != 1 {
		t.Fatalf("wrong result not detected: %+v", r)
	}
}

func TestHistoryCorruptionIsDetected(t *testing.T) {
	d := testutil.NewDB(t)
	h := goodHistory()
	dup := append(append([]ev{}, h[:2]...), ev{"StepCompleted", 0, "s1", 11})
	dup = append(dup, h[2:]...)
	insertRun(t, d, "dup", "completed", `"ok"`, dup)
	twoTerminals := append(append([]ev{}, h...), ev{"WorkflowFailed", -1, "", 12})
	insertRun(t, d, "two", "completed", `"ok"`, twoTerminals)
	r := run(t, d, []check.Expectation{expect("dup"), expect("two")}, nil)
	joined := strings.Join(r.HistoryViolations, "\n")
	for _, want := range []string{"dup: command 0 has 2 StepCompleted events", "dup: step s1 completed 2 times",
		"two: terminal event WorkflowCompleted at seq 5 is not last", "two: 2 terminal events"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing violation %q in:\n%s", want, joined)
		}
	}
}

func TestSignalCountIsChecked(t *testing.T) {
	d := testutil.NewDB(t)
	h := goodHistory()
	noSignal := append(append([]ev{}, h[:2]...), h[3:]...)
	// renumber commands is unnecessary: checker counts SignalReceived events
	insertRun(t, d, "a", "completed", `"ok"`, noSignal)
	r := run(t, d, []check.Expectation{expect("a")}, []check.Execution{{RunID: "a", Step: "s1", LeaseToken: 10}, {RunID: "a", Step: "s2", LeaseToken: 12}})
	if len(r.SignalViolations) != 1 {
		t.Fatalf("signal violation not detected: %+v", r)
	}
}

func TestDeadTasksFailTheCheck(t *testing.T) {
	d := testutil.NewDB(t)
	if _, err := d.Pool.Exec(context.Background(), `INSERT INTO dead_jobs (id, queue, payload, attempts, max_attempts, created_at)
		VALUES (1, 'default', '{}', 10, 10, now())`); err != nil {
		t.Fatal(err)
	}
	if r := run(t, d, nil, nil); r.OK() || r.DeadTasks != 1 {
		t.Fatalf("dead task not reported: %+v", r)
	}
}
