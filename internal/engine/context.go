package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

// ErrSuspended is returned by Step, Sleep and WaitSignal when the run cannot
// continue in this task (a timer has not fired, a retry is not due, no signal
// has arrived). Workflow code must return it unchanged. If code swallows it,
// the engine still suspends the run: the Context remembers it was suspended.
var ErrSuspended = errors.New("engine: workflow suspended")

// ErrCancelled is returned by workflow calls once cancellation of the run has
// been requested. The run ends with status "cancelled".
var ErrCancelled = errors.New("engine: workflow cancelled")

// NondeterminismError means the workflow code no longer matches the run's
// recorded history: at some position the code made a different call (another
// step name, a sleep instead of a step, ...) than the one recorded, or it
// finished while history shows more calls. Continuing would mix results of
// one version of the code into another, so the engine stops, writes nothing,
// and keeps retrying the task (with backoff) until compatible code is deployed.
type NondeterminismError struct {
	RunID     string
	CommandID int
	Recorded  string // what history says happened at this position
	Code      string // what the current code asked for
}

func (e *NondeterminismError) Error() string {
	return fmt.Sprintf("nondeterminism in run %s at command %d: history has %s but the workflow code now calls %s "+
		"(the workflow definition changed while this run was in progress; deploy the previous version "+
		"for in-flight runs or start new runs for the new version)",
		e.RunID, e.CommandID, e.Recorded, e.Code)
}

// neverWake is the wake time of a run that waits only for a signal.
var neverWake = time.Date(2999, 1, 1, 0, 0, 0, 0, time.UTC)

// Context is passed to workflow code. It replays recorded results and records
// new ones. It is only valid during one task execution, on one goroutine.
type Context struct {
	ctx           context.Context
	runID         string
	hist          *history
	next          int                   // command id the next call gets
	clock         func() time.Time      // estimate of the database clock (see newClock)
	append        func(ev *Event) error // fenced append to history
	consumeSignal func(name string, ev *Event) (bool, error)
	cancelled     func() bool // has cancellation been requested?
	leaseToken    int64

	suspended bool
	wakeAt    time.Time
	fatal     error // sticky: NondeterminismError or ErrCancelled
}

// RunID returns the id of the running workflow.
func (c *Context) RunID() string { return c.runID }

func (c *Context) suspend(at time.Time) error {
	if !c.suspended || at.Before(c.wakeAt) {
		c.wakeAt = at
	}
	c.suspended = true
	return ErrSuspended
}

// begin allocates the next command id and checks it against history. Every
// workflow call starts here. It returns a non-nil error if the call must not
// proceed: already suspended, cancelled, or not matching history.
func (c *Context) begin(kind commandKind, name string) (int, error) {
	if c.fatal != nil {
		return 0, c.fatal
	}
	if c.suspended {
		return 0, ErrSuspended
	}
	if c.cancelled != nil && c.cancelled() {
		c.fatal = ErrCancelled
		return 0, ErrCancelled
	}
	cmd := c.next
	c.next++
	if evs := c.hist.byCommand[cmd]; len(evs) > 0 {
		recKind, recName := kindOf(evs[0].Type), evs[0].Name
		if recKind != kind || recName != name {
			c.fatal = &NondeterminismError{
				RunID: c.runID, CommandID: cmd,
				Recorded: fmt.Sprintf("%s %q", recKind, recName),
				Code:     fmt.Sprintf("%s %q", kind, name),
			}
			return 0, c.fatal
		}
	}
	return cmd, nil
}

// checkFinished is called when workflow code returns. If history records more
// commands than the code made, the code has lost steps since the run began.
func (c *Context) checkFinished() error {
	if c.fatal != nil {
		return c.fatal
	}
	if n := c.hist.commandCount(); n > c.next {
		evs := c.hist.byCommand[c.next]
		c.fatal = &NondeterminismError{
			RunID: c.runID, CommandID: c.next,
			Recorded: fmt.Sprintf("%s %q", kindOf(evs[0].Type), evs[0].Name),
			Code:     "return (the workflow finished without making this call)",
		}
		return c.fatal
	}
	return nil
}

func (c *Context) record(ev Event) error {
	if c.fatal != nil {
		return c.fatal // never write after detecting a mismatch
	}
	ev.Seq = c.hist.nextSeq()
	if err := c.append(&ev); err != nil {
		return err
	}
	c.hist.add(ev)
	return nil
}

// RetryPolicy controls how a failed step is retried. Retries are durable: the
// failed attempt is recorded in history and the run sleeps until the retry
// time, so a crash during the backoff does not lose or repeat anything.
type RetryPolicy struct {
	MaxAttempts        int // total attempts, including the first; 1 = no retries
	InitialInterval    time.Duration
	BackoffCoefficient float64
	MaxInterval        time.Duration
}

// DefaultRetryPolicy is used when a step does not specify one.
var DefaultRetryPolicy = RetryPolicy{
	MaxAttempts: 3, InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: time.Minute,
}

func (p RetryPolicy) delay(failedAttempt int) time.Duration {
	coef := p.BackoffCoefficient
	if coef < 1 {
		coef = 1
	}
	d := float64(p.InitialInterval) * math.Pow(coef, float64(failedAttempt-1))
	if p.MaxInterval > 0 && d > float64(p.MaxInterval) {
		d = float64(p.MaxInterval)
	}
	return time.Duration(d)
}

// StepOption configures one step.
type StepOption func(*stepOptions)

type stepOptions struct{ retry RetryPolicy }

// WithRetry sets the step's retry policy.
func WithRetry(p RetryPolicy) StepOption { return func(o *stepOptions) { o.retry = p } }

// StepInfo is given to step functions.
type StepInfo struct {
	RunID     string
	Name      string
	CommandID int
	Attempt   int
	// LeaseToken is the fencing token of the task executing the step. It
	// strictly increases each time the run changes hands, so downstream
	// systems can reject writes from a worker that has been replaced.
	LeaseToken int64
}

// IdempotencyKey is stable across every attempt and every re-execution of this
// step in this run. Pass it to external systems so they can drop duplicates:
// it is the answer to the "crashed after the side effect, before the result
// was saved" gap.
func (i StepInfo) IdempotencyKey() string {
	return fmt.Sprintf("%s/%d/%s", i.RunID, i.CommandID, i.Name)
}

// StepError is returned by Step when the step failed on its final attempt
// (or with a non-retryable error). It is replayed from history identically.
type StepError struct {
	Name     string
	Attempts int
	Message  string
}

func (e *StepError) Error() string {
	return fmt.Sprintf("step %q failed after %d attempt(s): %s", e.Name, e.Attempts, e.Message)
}

type nonRetryable struct{ err error }

func (n nonRetryable) Error() string { return n.err.Error() }
func (n nonRetryable) Unwrap() error { return n.err }

// NonRetryable marks an error so the step fails immediately without retries.
func NonRetryable(err error) error { return nonRetryable{err} }

// Step runs fn at most once successfully per run: the first time the workflow
// reaches this point, fn is executed and its result saved to history; on any
// later replay of the workflow (after a crash, a timer, a retry) the saved
// result is returned and fn is not called.
//
// fn's context is cancelled if the worker loses its lease (a heartbeat fails)
// or the run is cancelled; long-running steps should honour it.
func Step[T any](c *Context, name string, fn func(ctx context.Context, info StepInfo) (T, error), opts ...StepOption) (T, error) {
	var zero T
	cmd, err := c.begin(kindStep, name)
	if err != nil {
		return zero, err
	}
	o := stepOptions{retry: DefaultRetryPolicy}
	for _, opt := range opts {
		opt(&o)
	}
	if o.retry.MaxAttempts < 1 {
		o.retry.MaxAttempts = 1
	}

	// Replay: a completed step returns its recorded output.
	if ev, ok := c.hist.find(cmd, EventStepCompleted); ok {
		var p StepCompletedPayload
		if err := json.Unmarshal(ev.Payload, &p); err != nil {
			return zero, fmt.Errorf("decode step %q payload: %w", name, err)
		}
		var out T
		if err := json.Unmarshal(p.Output, &out); err != nil {
			return zero, fmt.Errorf("decode step %q output: %w", name, err)
		}
		return out, nil
	}
	// Replay: a step that failed for good fails again, identically.
	var lastFail StepFailedPayload
	if ev, ok := c.hist.find(cmd, EventStepFailed); ok {
		if err := json.Unmarshal(ev.Payload, &lastFail); err != nil {
			return zero, err
		}
		if lastFail.Final {
			return zero, &StepError{Name: name, Attempts: lastFail.Attempt, Message: lastFail.Error}
		}
		// A retry is scheduled; if it is not due yet, wait.
		if lastFail.NextRetryAt != nil && c.clock().Before(*lastFail.NextRetryAt) {
			return zero, c.suspend(*lastFail.NextRetryAt)
		}
	}

	attempt := c.hist.count(cmd, EventStepFailed) + 1
	info := StepInfo{RunID: c.runID, Name: name, CommandID: cmd, Attempt: attempt, LeaseToken: c.leaseToken}
	out, err := runStep(c.ctx, fn, info)
	if err == nil {
		raw, merr := json.Marshal(out)
		if merr != nil {
			return zero, fmt.Errorf("encode step %q output: %w", name, merr)
		}
		if err := c.record(Event{Type: EventStepCompleted, CommandID: intPtr(cmd), Name: name,
			Payload: mustJSON(StepCompletedPayload{Output: raw})}); err != nil {
			return zero, err
		}
		return out, nil
	}
	if c.ctx.Err() != nil {
		// The task was interrupted (lease lost or run cancelled). That is not
		// the step's failure; record nothing.
		if c.cancelled != nil && c.cancelled() {
			c.fatal = ErrCancelled
			return zero, ErrCancelled
		}
		return zero, fmt.Errorf("step %q interrupted: %w", name, context.Cause(c.ctx))
	}

	var nr nonRetryable
	final := attempt >= o.retry.MaxAttempts || errors.As(err, &nr)
	p := StepFailedPayload{Attempt: attempt, Error: err.Error(), Final: final}
	if !final {
		at := c.clock().Add(o.retry.delay(attempt))
		p.NextRetryAt = &at
	}
	if rerr := c.record(Event{Type: EventStepFailed, CommandID: intPtr(cmd), Name: name, Payload: mustJSON(p)}); rerr != nil {
		return zero, rerr
	}
	if final {
		return zero, &StepError{Name: name, Attempts: attempt, Message: err.Error()}
	}
	return zero, c.suspend(*p.NextRetryAt)
}

// runStep calls fn, converting a panic into an error so that one bad step
// fails (and is retried) like any other error instead of crashing the worker.
func runStep[T any](ctx context.Context, fn func(context.Context, StepInfo) (T, error), info StepInfo) (out T, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("step panicked: %v", r)
		}
	}()
	return fn(ctx, info)
}

// Sleep is a durable timer. The fire time is recorded the first time the
// workflow reaches this call; the run's task is released until then, so no
// worker is held while waiting, and a restart does not reset the timer.
func Sleep(c *Context, name string, d time.Duration) error {
	cmd, err := c.begin(kindTimer, name)
	if err != nil {
		return err
	}
	if _, ok := c.hist.find(cmd, EventTimerFired); ok {
		return nil
	}
	var fireAt time.Time
	if ev, ok := c.hist.find(cmd, EventTimerStarted); ok {
		var p TimerStartedPayload
		if err := json.Unmarshal(ev.Payload, &p); err != nil {
			return err
		}
		fireAt = p.FireAt
	} else {
		fireAt = c.clock().Add(d)
		if err := c.record(Event{Type: EventTimerStarted, CommandID: intPtr(cmd), Name: name,
			Payload: mustJSON(TimerStartedPayload{FireAt: fireAt, DurationMs: d.Milliseconds()})}); err != nil {
			return err
		}
	}
	if c.clock().Before(fireAt) {
		return c.suspend(fireAt)
	}
	return c.record(Event{Type: EventTimerFired, CommandID: intPtr(cmd), Name: name, Payload: json.RawMessage(`{}`)})
}

// WaitSignal blocks the workflow until a signal called name is sent to the
// run (see Engine.Signal), and returns its payload. Signals sent before the
// workflow reaches this call wait in the inbox; each signal is delivered to
// exactly one WaitSignal, oldest first. While waiting, no worker is held.
func WaitSignal(c *Context, name string) (json.RawMessage, error) {
	cmd, err := c.begin(kindSignal, name)
	if err != nil {
		return nil, err
	}
	if ev, ok := c.hist.find(cmd, EventSignalReceived); ok {
		var p SignalReceivedPayload
		if err := json.Unmarshal(ev.Payload, &p); err != nil {
			return nil, err
		}
		return p.Value, nil
	}
	ev := Event{Seq: c.hist.nextSeq(), Type: EventSignalReceived, CommandID: intPtr(cmd), Name: name}
	found, err := c.consumeSignal(name, &ev)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, c.suspend(neverWake)
	}
	c.hist.add(ev)
	var p SignalReceivedPayload
	_ = json.Unmarshal(ev.Payload, &p)
	return p.Value, nil
}
