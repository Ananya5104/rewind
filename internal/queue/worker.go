package queue

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Handler processes one job. Returning nil completes the job; returning an
// error records a failed attempt; returning ErrHandled means the handler has
// already finished the job itself (completed or rescheduled it in its own
// transaction) and the worker must not touch it.
type Handler func(ctx context.Context, job Job) error

// ErrHandled is returned by a Handler that finished the job itself.
var ErrHandled = errors.New("queue: job finished by handler")

// Worker polls one queue and runs up to Concurrency handlers at once.
type Worker struct {
	Queue        *Queue
	QueueName    string
	Name         string        // lease owner, for debugging
	Lease        time.Duration // how long a claim is valid
	Concurrency  int
	PollInterval time.Duration // sleep when the queue is empty
	Handler      Handler
	Logger       *slog.Logger
}

// Run processes jobs until ctx is cancelled, then waits for in-flight handlers.
func (w *Worker) Run(ctx context.Context) error {
	if w.Concurrency <= 0 {
		w.Concurrency = 1
	}
	if w.PollInterval <= 0 {
		w.PollInterval = 100 * time.Millisecond
	}
	if w.Logger == nil {
		w.Logger = slog.Default()
	}
	slots := make(chan struct{}, w.Concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()

	for ctx.Err() == nil {
		free := w.Concurrency - len(slots)
		if free == 0 {
			// Wait for a slot to free up.
			select {
			case slots <- struct{}{}:
				<-slots
			case <-ctx.Done():
			}
			continue
		}
		jobs, err := w.Queue.Claim(ctx, w.QueueName, w.Name, w.Lease, free)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			w.Logger.Error("claim failed", "err", err)
			sleep(ctx, w.PollInterval)
			continue
		}
		if len(jobs) == 0 {
			sleep(ctx, w.PollInterval)
			continue
		}
		for _, job := range jobs {
			slots <- struct{}{}
			wg.Add(1)
			go func(job Job) {
				defer wg.Done()
				defer func() { <-slots }()
				w.process(ctx, job)
			}(job)
		}
	}
	return nil
}

func (w *Worker) process(ctx context.Context, job Job) {
	herr := w.Handler(ctx, job)
	if errors.Is(herr, ErrHandled) {
		return
	}
	// Use a fresh context so a shutdown signal does not stop us recording the
	// outcome of work that already happened.
	finishCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if herr == nil {
		if err := w.Queue.Complete(finishCtx, job); err != nil {
			w.logFinishErr("complete", job, err)
		}
		return
	}
	dead, err := w.Queue.Fail(finishCtx, job, herr)
	if err != nil {
		w.logFinishErr("fail", job, err)
		return
	}
	if dead {
		w.Logger.Warn("job dead-lettered", "job", job.ID, "attempts", job.Attempts, "err", herr)
	}
}

func (w *Worker) logFinishErr(op string, job Job, err error) {
	if errors.Is(err, ErrLeaseLost) {
		w.Logger.Warn("lease lost before "+op+"; result discarded", "job", job.ID, "token", job.LeaseToken)
		return
	}
	w.Logger.Error(op+" failed", "job", job.ID, "err", err)
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
