// Package engine runs durable workflows written in Go on top of the Postgres
// job queue.
//
// Execution model (replay): a workflow is ordinary code that calls
// engine.Step, engine.Sleep and engine.WaitSignal. Each call is a "command"
// with a position (0, 1, 2, ...). The first time a command runs, its result is
// appended to the run's event history. Whenever the run is picked up again
// (after a crash, a timer, a retry backoff, a signal) the workflow function is
// called from the top; each command finds its recorded result and returns it
// without re-executing, until the code reaches the first command with no
// result yet, which then runs live.
package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"rewind/internal/queue"
)

// WorkflowFunc is a workflow definition. It must be deterministic: given the
// same input and the same recorded results it must make the same sequence of
// Step/Sleep/WaitSignal calls. All side effects belong inside steps.
type WorkflowFunc func(ctx *Context, input json.RawMessage) (any, error)

// Engine starts, signals, cancels and inspects workflow runs.
type Engine struct {
	store *Store
}

// New returns an Engine on pool.
func New(pool *pgxpool.Pool) *Engine { return &Engine{store: NewStore(pool)} }

// Store returns the persistence layer.
func (e *Engine) Store() *Store { return e.store }

// StartOptions tunes Start.
type StartOptions struct {
	ID        string // run id; generated if empty. Starting an existing id returns ErrRunExists.
	TaskQueue string // default "default"
}

// Start creates a run and schedules it. It returns the run id.
func (e *Engine) Start(ctx context.Context, workflowType string, input any, opts StartOptions) (string, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return "", fmt.Errorf("encode input: %w", err)
	}
	if opts.ID == "" {
		opts.ID = NewID()
	}
	if opts.TaskQueue == "" {
		opts.TaskQueue = "default"
	}
	if err := e.store.CreateRun(ctx, opts.ID, workflowType, opts.TaskQueue, raw); err != nil {
		return opts.ID, err
	}
	return opts.ID, nil
}

// Signal sends a named signal with a JSON-encodable payload to a running run.
func (e *Engine) Signal(ctx context.Context, runID, name string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return e.store.SendSignal(ctx, runID, name, raw)
}

// Cancel requests cancellation of a running run.
func (e *Engine) Cancel(ctx context.Context, runID, reason string) error {
	return e.store.RequestCancel(ctx, runID, reason)
}

// NewID returns a random UUIDv4 string.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// Worker executes workflow tasks from one task queue.
type Worker struct {
	Engine      *Engine
	TaskQueue   string
	Name        string
	Workflows   map[string]WorkflowFunc
	Concurrency int
	Lease       time.Duration // default 30s; renewed by heartbeats every Lease/3
	Poll        time.Duration // default 50ms
	Logger      *slog.Logger
}

// Run executes tasks until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	if w.Lease == 0 {
		w.Lease = 30 * time.Second
	}
	if w.Poll == 0 {
		w.Poll = 50 * time.Millisecond
	}
	if w.TaskQueue == "" {
		w.TaskQueue = "default"
	}
	if w.Logger == nil {
		w.Logger = slog.Default()
	}
	q := queue.New(w.Engine.store.pool, queue.Backoff{Base: 500 * time.Millisecond, Max: time.Minute, Jitter: true})
	qw := &queue.Worker{
		Queue: q, QueueName: w.TaskQueue, Name: w.Name, Lease: w.Lease,
		Concurrency: w.Concurrency, PollInterval: w.Poll, Logger: w.Logger,
		Handler: w.handleTask,
	}
	return qw.Run(ctx)
}

type taskPayload struct {
	RunID string `json:"run_id"`
}

// handleTask advances one run as far as it can go, then finishes the task
// itself (ErrHandled) or returns an error so the queue retries the task.
func (w *Worker) handleTask(ctx context.Context, job queue.Job) error {
	var p taskPayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return fmt.Errorf("bad task payload: %w", err)
	}
	err := w.executeTask(ctx, job, p.RunID)
	if err == nil {
		return queue.ErrHandled
	}
	if errors.Is(err, queue.ErrLeaseLost) || errors.Is(err, ErrHistoryConflict) {
		// Someone else owns this run now. Whatever we did is discarded.
		w.Logger.Warn("lost ownership of run; abandoning task", "run", p.RunID, "token", job.LeaseToken, "err", err)
		return queue.ErrHandled
	}
	var nd *NondeterminismError
	if errors.As(err, &nd) {
		w.Logger.Error("workflow code does not match history; run is blocked until compatible code is deployed",
			"run", p.RunID, "err", err)
	} else {
		w.Logger.Error("workflow task failed; will retry", "run", p.RunID, "err", err)
	}
	_ = w.Engine.store.RecordTaskError(context.Background(), p.RunID, err.Error())
	return err
}

func (w *Worker) executeTask(ctx context.Context, job queue.Job, runID string) error {
	s := w.Engine.store
	run, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if run.Status != StatusRunning {
		return queue.CompleteWith(ctx, s.pool, job) // stale task for a finished run
	}
	events, err := s.History(ctx, runID)
	if err != nil {
		return err
	}
	hist := newHistory(events)
	if run.CancelRequested {
		return w.finishCancelled(ctx, run, job, hist)
	}
	fn, ok := w.Workflows[run.WorkflowType]
	if !ok {
		return fmt.Errorf("no workflow registered for type %q on this worker", run.WorkflowType)
	}
	clock, err := newClock(ctx, s)
	if err != nil {
		return err
	}

	// The task context is cancelled when a heartbeat finds the lease gone or
	// the run cancelled, so long-running steps can stop early.
	taskCtx, cancelTask := context.WithCancelCause(ctx)
	defer cancelTask(nil)
	var cancelRequested atomic.Bool
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		w.heartbeat(taskCtx, cancelTask, &cancelRequested, runID, job)
	}()
	defer func() { cancelTask(nil); <-hbDone }()

	wctx := &Context{
		ctx:   taskCtx,
		runID: runID,
		hist:  hist,
		clock: clock,
		append: func(ev *Event) error {
			if err := s.Append(taskCtx, runID, job, ev); err != nil {
				return infraError{err}
			}
			return nil
		},
		consumeSignal: func(name string, ev *Event) (bool, error) {
			found, err := s.consumeSignal(taskCtx, runID, job, name, ev)
			if err != nil {
				return false, infraError{err}
			}
			return found, nil
		},
		cancelled:  cancelRequested.Load,
		leaseToken: job.LeaseToken,
	}

	result, wfErr := callWorkflow(fn, wctx, run.Input)
	if wfErr == nil && !wctx.suspended {
		wfErr = wctx.checkFinished()
	}

	var nd *NondeterminismError
	switch {
	case errors.As(wctx.fatal, &nd):
		// Checked first: user code may have swallowed the error. Nothing was
		// written after the mismatch; fail the task so it is retried later.
		return nd
	case errors.Is(wctx.fatal, ErrCancelled) || (wfErr != nil && cancelRequested.Load()):
		return w.finishCancelled(ctx, run, job, wctx.hist)
	case wctx.suspended:
		return s.Suspend(ctx, runID, job, wctx.wakeAt)
	}

	if wfErr != nil {
		var pe *panicError
		if errors.As(wfErr, &pe) || isInfraError(wfErr) || errors.Is(wfErr, queue.ErrLeaseLost) ||
			errors.Is(wfErr, ErrHistoryConflict) || taskCtx.Err() != nil {
			// Not the workflow's decision to fail: a bug or an infrastructure
			// problem. Fail the task so it is retried (possibly after a fix is
			// deployed); history is untouched.
			return wfErr
		}
		ev := &Event{Seq: wctx.hist.nextSeq(), Type: EventWorkflowFailed,
			Payload: mustJSON(WorkflowFailedPayload{Error: wfErr.Error()})}
		return s.FinishRun(ctx, runID, job, ev, StatusFailed, nil, wfErr.Error())
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("encode workflow result: %w", err)
	}
	ev := &Event{Seq: wctx.hist.nextSeq(), Type: EventWorkflowCompleted,
		Payload: mustJSON(WorkflowCompletedPayload{Result: raw})}
	return s.FinishRun(ctx, runID, job, ev, StatusCompleted, raw, "")
}

func (w *Worker) finishCancelled(ctx context.Context, run Run, job queue.Job, h *history) error {
	reason := run.CancelReason
	if reason == "" {
		// Cancel was requested after this task loaded the run; reload the reason.
		if r, err := w.Engine.store.GetRun(context.WithoutCancel(ctx), run.ID); err == nil {
			reason = r.CancelReason
		}
	}
	ev := &Event{Seq: h.nextSeq(), Type: EventWorkflowCancelled, Payload: mustJSON(WorkflowCancelledPayload{Reason: reason})}
	return w.Engine.store.FinishRun(ctx, run.ID, job, ev, StatusCancelled, nil, "cancelled: "+reason)
}

// heartbeat renews the task's lease every Lease/3 until ctx ends. If the lease
// is gone (we were frozen or partitioned and someone else took the run), it
// cancels the task context with ErrLeaseLost. If cancellation was requested,
// it sets the flag and cancels the task context so steps stop early.
func (w *Worker) heartbeat(ctx context.Context, cancelTask context.CancelCauseFunc, cancelRequested *atomic.Bool, runID string, job queue.Job) {
	t := time.NewTicker(w.Lease / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		hbCtx, cancel := context.WithTimeout(ctx, w.Lease/3)
		cr, err := w.Engine.store.heartbeat(hbCtx, runID, job, w.Lease)
		cancel()
		switch {
		case errors.Is(err, queue.ErrLeaseLost):
			w.Logger.Warn("heartbeat: lease lost", "run", runID, "token", job.LeaseToken)
			cancelTask(queue.ErrLeaseLost)
			return
		case err != nil:
			if ctx.Err() == nil {
				w.Logger.Warn("heartbeat failed; will retry", "run", runID, "err", err)
			}
		case cr:
			cancelRequested.Store(true)
			cancelTask(ErrCancelled)
			return
		}
	}
}

type panicError struct{ v any }

func (p *panicError) Error() string { return fmt.Sprintf("workflow code panicked: %v", p.v) }

func callWorkflow(fn WorkflowFunc, c *Context, input json.RawMessage) (res any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &panicError{r}
		}
	}()
	return fn(c, input)
}

// infraError wraps errors from the engine's own persistence calls made through
// the Context (as opposed to errors returned by workflow logic).
type infraError struct{ err error }

func (e infraError) Error() string { return "engine persistence error: " + e.err.Error() }
func (e infraError) Unwrap() error { return e.err }

func isInfraError(err error) bool {
	var ie infraError
	return errors.As(err, &ie)
}

// newClock returns a function estimating the database clock: it reads now()
// once and then advances with the local monotonic clock. Deadlines (timers,
// retry times) are always expressed in database time so that workers with
// skewed clocks agree on them.
func newClock(ctx context.Context, s *Store) (func() time.Time, error) {
	dbNow, err := s.now(ctx)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	// Truncate to microseconds: Postgres timestamptz has microsecond
	// precision. Without this, a fire time stored in history (nanoseconds, in
	// JSON) is later than the same instant stored in jobs.run_at, and the task
	// wakes a fraction of a microsecond "early" (bug B-1 in DECISIONS.md).
	return func() time.Time { return dbNow.Add(time.Since(start)).Truncate(time.Microsecond) }, nil
}
