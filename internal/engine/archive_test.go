package engine_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"rewind/internal/engine"
	"rewind/internal/testutil"
)

func TestArchiveMovesFinishedRunsAndKeepsThemReadable(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	c := &pipelineCounts{}
	waiter := func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		return engine.WaitSignal(ctx, "never")
	}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"pipe": pipeline(c), "wait": waiter})

	var done []string
	for i := 0; i < 5; i++ {
		id, _ := eng.Start(ctx, "pipe", nil, engine.StartOptions{})
		done = append(done, id)
	}
	running, _ := eng.Start(ctx, "wait", nil, engine.StartOptions{})
	if err := eng.Signal(ctx, running, "other", 1); err != nil { // a pending signal that must stay
		t.Fatal(err)
	}
	for _, id := range done {
		waitStatus(t, eng, id, engine.StatusCompleted, 10*time.Second)
	}
	srcEvents, _ := eng.Store().History(ctx, done[0])

	// Nothing is old enough yet.
	if n, err := eng.Store().ArchiveRuns(ctx, time.Hour, 100); err != nil || n != 0 {
		t.Fatalf("archive(1h) = %d, %v; want 0", n, err)
	}
	// Batches of 2: 2 + 2 + 1, then 0.
	total := 0
	for _, want := range []int{2, 2, 1, 0} {
		n, err := eng.Store().ArchiveRuns(ctx, 0, 2)
		if err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Fatalf("batch archived %d, want %d", n, want)
		}
		total += n
	}

	count := func(sql string, args ...any) int {
		var n int
		if err := d.Pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Hot tables now hold only the running run.
	if n := count(`SELECT count(*) FROM workflow_runs`); n != 1 {
		t.Fatalf("%d runs left in the hot table, want 1", n)
	}
	if n := count(`SELECT count(*) FROM workflow_events WHERE run_id <> $1`, running); n != 0 {
		t.Fatalf("%d archived events left in the hot table", n)
	}
	if n := count(`SELECT count(*) FROM jobs WHERE key <> 'run:' || $1`, running); n != 0 {
		t.Fatalf("%d task rows of archived runs left", n)
	}
	if n := count(`SELECT count(*) FROM workflow_signals WHERE run_id = $1`, running); n != 1 {
		t.Fatalf("the running run's signal was touched")
	}
	if n := count(`SELECT count(*) FROM archived_runs`); n != 5 {
		t.Fatalf("%d archived runs, want 5", n)
	}

	// Archived runs remain readable through the normal API.
	r, err := eng.Store().GetRun(ctx, done[0])
	if err != nil || !r.Archived || r.Status != engine.StatusCompleted {
		t.Fatalf("archived run: %+v, %v", r, err)
	}
	evs, err := eng.Store().History(ctx, done[0])
	if err != nil || len(evs) != len(srcEvents) || evs[len(evs)-1].Type != engine.EventWorkflowCompleted {
		t.Fatalf("archived history: %d events (want %d), %v", len(evs), len(srcEvents), err)
	}

	// The time-travel debugger can still fork from an archived run.
	fork, err := eng.Store().ForkRun(ctx, engine.ForkOptions{SourceRunID: done[0], AtCommand: 2, Output: json.RawMessage(`30`)})
	if err != nil {
		t.Fatal(err)
	}
	fr := waitStatus(t, eng, fork, engine.StatusCompleted, 10*time.Second)
	if string(fr.Result) != `"published ***"` {
		t.Fatalf("fork of archived run: %s", fr.Result)
	}

	// Outside an archiving transaction, history is still append-only.
	_, err = d.Pool.Exec(ctx, `DELETE FROM workflow_events WHERE run_id = $1`, running)
	if err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("delete outside archiving: %v", err)
	}
}
