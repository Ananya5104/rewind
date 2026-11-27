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

// pipeline: fetch -> transform -> publish; each step counts its executions.
type pipelineCounts struct{ fetch, transform, publish atomic.Int32 }

func pipeline(c *pipelineCounts) engine.WorkflowFunc {
	return func(ctx *engine.Context, _ json.RawMessage) (any, error) {
		raw, err := engine.Step(ctx, "fetch", func(context.Context, engine.StepInfo) (int, error) {
			c.fetch.Add(1)
			return 10, nil
		})
		if err != nil {
			return nil, err
		}
		if err := engine.Sleep(ctx, "pause", time.Millisecond); err != nil {
			return nil, err
		}
		doubled, err := engine.Step(ctx, "transform", func(context.Context, engine.StepInfo) (int, error) {
			c.transform.Add(1)
			return raw * 2, nil
		})
		if err != nil {
			return nil, err
		}
		return engine.Step(ctx, "publish", func(context.Context, engine.StepInfo) (string, error) {
			c.publish.Add(1)
			return "published " + strings.Repeat("*", doubled/10), nil
		})
	}
}

func TestForkWithEditedOutputReusesPrefixAndRunsTheRest(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	c := &pipelineCounts{}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"pipe": pipeline(c)})
	src, _ := eng.Start(ctx, "pipe", nil, engine.StartOptions{})
	run := waitStatus(t, eng, src, engine.StatusCompleted, 10*time.Second)
	if string(run.Result) != `"published **"` {
		t.Fatalf("source result %s", run.Result)
	}

	// Rewind to "transform" (command 2) and pretend it returned 50.
	fork, err := eng.Store().ForkRun(ctx, engine.ForkOptions{SourceRunID: src, AtCommand: 2, Output: json.RawMessage(`50`)})
	if err != nil {
		t.Fatal(err)
	}
	frun := waitStatus(t, eng, fork, engine.StatusCompleted, 10*time.Second)
	if string(frun.Result) != `"published *****"` {
		t.Fatalf("fork result %s", frun.Result)
	}
	if c.fetch.Load() != 1 || c.transform.Load() != 1 || c.publish.Load() != 2 {
		t.Fatalf("executions fetch=%d transform=%d publish=%d; want 1, 1 (source only), 2",
			c.fetch.Load(), c.transform.Load(), c.publish.Load())
	}
	if frun.ForkedFrom != src || frun.ForkedAtCommand == nil || *frun.ForkedAtCommand != 2 {
		t.Fatalf("lineage: %+v", frun)
	}

	evs, _ := eng.Store().History(ctx, fork)
	got := []string{}
	for _, e := range evs {
		tag := string(e.Type)
		switch {
		case e.Edited:
			tag += "(edited)"
		case e.SourceRunID != nil:
			tag += "(copied)"
		}
		got = append(got, tag)
	}
	want := "WorkflowStarted(copied),StepCompleted(copied),TimerStarted(copied),TimerFired(copied)," +
		"StepCompleted(edited),StepCompleted,WorkflowCompleted"
	if strings.Join(got, ",") != want {
		t.Fatalf("fork history:\n got %s\nwant %s", strings.Join(got, ","), want)
	}
	// The source run is untouched.
	if srcEvs, _ := eng.Store().History(ctx, src); len(srcEvs) != 7 {
		t.Fatalf("source history changed: %d events", len(srcEvs))
	}
}

func TestForkWithoutEditReRunsFromThatStep(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	c := &pipelineCounts{}
	runWorker(t, eng, map[string]engine.WorkflowFunc{"pipe": pipeline(c)})
	src, _ := eng.Start(ctx, "pipe", nil, engine.StartOptions{})
	waitStatus(t, eng, src, engine.StatusCompleted, 10*time.Second)
	fork, err := eng.Store().ForkRun(ctx, engine.ForkOptions{SourceRunID: src, AtCommand: 2})
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, eng, fork, engine.StatusCompleted, 10*time.Second)
	if c.fetch.Load() != 1 || c.transform.Load() != 2 || c.publish.Load() != 2 {
		t.Fatalf("executions fetch=%d transform=%d publish=%d", c.fetch.Load(), c.transform.Load(), c.publish.Load())
	}
}

func TestInvalidForksAreRejected(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	eng := engine.New(d.Pool)
	runWorker(t, eng, map[string]engine.WorkflowFunc{"pipe": pipeline(&pipelineCounts{})})
	src, _ := eng.Start(ctx, "pipe", nil, engine.StartOptions{})
	waitStatus(t, eng, src, engine.StatusCompleted, 10*time.Second)
	cases := map[string]engine.ForkOptions{
		"unrecorded command": {SourceRunID: src, AtCommand: 9},
		"edit a timer":       {SourceRunID: src, AtCommand: 1, Output: json.RawMessage(`1`)},
		"invalid json":       {SourceRunID: src, AtCommand: 0, Output: json.RawMessage(`{nope`)},
	}
	for name, o := range cases {
		if _, err := eng.Store().ForkRun(ctx, o); !errors.Is(err, engine.ErrInvalidFork) {
			t.Errorf("%s: want ErrInvalidFork, got %v", name, err)
		}
	}
	if _, err := eng.Store().ForkRun(ctx, engine.ForkOptions{SourceRunID: "nope"}); !errors.Is(err, engine.ErrRunNotFound) {
		t.Errorf("unknown source: %v", err)
	}
}
