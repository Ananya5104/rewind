package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

// ErrSuspended is returned by Step and Sleep when the run cannot continue in
// this task (a timer has not fired yet, or a failed step is waiting for its
// retry). Workflow code must return it unchanged. If code swallows it anyway,
// the engine still suspends the run: the Context remembers it was suspended.
var ErrSuspended = errors.New("engine: workflow suspended")

// Context is passed to workflow code. It replays recorded results and records
// new ones. It is only valid during one task execution, on one goroutine.
type Context struct {
	ctx    context.Context
	runID  string
	hist   *history
	next   int       // command id the next Step/Sleep call gets
	clock  func() time.Time // estimate of the database clock (see newClock)
	append func(ev *Event) error

	suspended bool
	wakeAt    time.Time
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

func (c *Context) record(ev Event) error {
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
func Step[T any](c *Context, name string, fn func(ctx context.Context, info StepInfo) (T, error), opts ...StepOption) (T, error) {
	var zero T
	if c.suspended {
		return zero, ErrSuspended
	}
	o := stepOptions{retry: DefaultRetryPolicy}
	for _, opt := range opts {
		opt(&o)
	}
	if o.retry.MaxAttempts < 1 {
		o.retry.MaxAttempts = 1
	}
	cmd := c.next
	c.next++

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
	info := StepInfo{RunID: c.runID, Name: name, CommandID: cmd, Attempt: attempt}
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
		// The task itself is being torn down; this is not the step's failure.
		return zero, c.ctx.Err()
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
	if c.suspended {
		return ErrSuspended
	}
	cmd := c.next
	c.next++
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
