// Package engine runs durable workflows written in Go on top of the Postgres
// job queue.
//
// Execution model (replay): a workflow is ordinary code that calls
// engine.Step and engine.Sleep. Each call is a "command" with a position
// (0, 1, 2, ...). The first time a command runs, its result is appended to the
// run's event history. Whenever the run is picked up again (after a crash, a
// timer, a retry backoff) the workflow function is called from the top; each
// command finds its recorded result and returns it without re-executing, until
// the code reaches the first command with no result yet, which then runs live.
package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"rewind/internal/queue"
)

// WorkflowFunc is a workflow definition. It must be deterministic: given the
// same input and the same recorded step results it must make the same
// sequence of Step/Sleep calls. All side effects belong inside steps.
type WorkflowFunc func(ctx *Context, input json.RawMessage) (any, error)

// Engine starts and inspects workflow runs.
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
	Lease       time.Duration // default 30s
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
	w.Logger.Error("workflow task failed; will retry", "run", p.RunID, "err", err)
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
	fn, ok := w.Workflows[run.WorkflowType]
	if !ok {
		return fmt.Errorf("no workflow registered for type %q on this worker", run.WorkflowType)
	}
	events, err := s.History(ctx, runID)
	if err != nil {
		return err
	}
	clock, err := newClock(ctx, s)
	if err != nil {
		return err
	}
	wctx := &Context{
		ctx:   ctx,
		runID: runID,
		hist:  newHistory(events),
		clock: clock,
		append: func(ev *Event) error {
			if err := s.Append(ctx, runID, job, ev); err != nil {
				return infraError{err}
			}
			return nil
		},
	}

	result, wfErr := callWorkflow(fn, wctx, run.Input)

	finishCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if wctx.suspended {
		return s.Suspend(finishCtx, runID, job, wctx.wakeAt)
	}
	if wfErr != nil {
		var se *StepError
		var pe *panicError
		switch {
		case errors.As(wfErr, &pe), errors.Is(wfErr, ErrHistoryConflict), errors.Is(wfErr, queue.ErrLeaseLost),
			ctx.Err() != nil, isInfraError(wfErr):
			// Not the workflow's decision to fail: a bug or an infrastructure
			// problem. Fail the task so it is retried (possibly after a fix
			// is deployed); history is untouched.
			return wfErr
		case errors.As(wfErr, &se):
			fallthrough
		default:
			ev := &Event{Seq: wctx.hist.nextSeq(), Type: EventWorkflowFailed,
				Payload: mustJSON(WorkflowFailedPayload{Error: wfErr.Error()})}
			return s.FinishRun(finishCtx, runID, job, ev, StatusFailed, nil, wfErr.Error())
		}
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("encode workflow result: %w", err)
	}
	ev := &Event{Seq: wctx.hist.nextSeq(), Type: EventWorkflowCompleted,
		Payload: mustJSON(WorkflowCompletedPayload{Result: raw})}
	return s.FinishRun(finishCtx, runID, job, ev, StatusCompleted, raw, "")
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
