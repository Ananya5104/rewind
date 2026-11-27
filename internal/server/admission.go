package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrOverloaded is returned when admission control rejects new work. Clients
// should back off and retry; the gRPC code is RESOURCE_EXHAUSTED (HTTP 429).
var ErrOverloaded = errors.New("server overloaded")

// Admission is backpressure for starting new runs (StartWorkflow, ForkRun).
//
// Without it, an arrival rate above capacity does not just queue up: every
// accepted start holds a database connection while it commits, starts crowd
// out the worker RPCs that finish runs, completions drop, and throughput
// collapses (measured in docs/steps/step-6.md). Two limits:
//
//   - MaxBacklog: reject starts on a queue whose runnable backlog (pending
//     tasks that are due now) is at or above this. Bounds queueing delay for
//     the work that is accepted. Refreshed every RefreshInterval.
//   - MaxConcurrentStarts: at most this many start transactions at once; a
//     start that cannot get a slot within SlotWait is rejected. Keeps the
//     connection pool available to workers, who drain the system.
//
// A limit of 0 disables it.
type Admission struct {
	MaxBacklog          int
	MaxConcurrentStarts int
	RefreshInterval     time.Duration
	SlotWait            time.Duration

	pool  *pgxpool.Pool
	log   *slog.Logger
	slots chan struct{}

	mu      sync.Mutex
	backlog map[string]int
}

// NewAdmission returns admission control with the given limits (0 = off).
func NewAdmission(pool *pgxpool.Pool, log *slog.Logger, maxBacklog, maxConcurrentStarts int) *Admission {
	a := &Admission{MaxBacklog: maxBacklog, MaxConcurrentStarts: maxConcurrentStarts,
		RefreshInterval: 250 * time.Millisecond, SlotWait: 100 * time.Millisecond,
		pool: pool, log: log, backlog: map[string]int{}}
	if maxConcurrentStarts > 0 {
		a.slots = make(chan struct{}, maxConcurrentStarts)
	}
	return a
}

// Run refreshes the backlog snapshot until ctx is cancelled.
func (a *Admission) Run(ctx context.Context) {
	if a == nil || a.MaxBacklog <= 0 {
		return
	}
	t := time.NewTicker(a.RefreshInterval)
	defer t.Stop()
	for {
		a.refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (a *Admission) refresh(ctx context.Context) {
	rows, err := a.pool.Query(ctx, `
		SELECT queue, count(*) FROM jobs WHERE status = 'pending' AND run_at <= now() GROUP BY queue`)
	if err != nil {
		return // keep the last snapshot; the database may be restarting
	}
	defer rows.Close()
	next := map[string]int{}
	for rows.Next() {
		var q string
		var n int
		if rows.Scan(&q, &n) == nil {
			next[q] = n
		}
	}
	if rows.Err() == nil {
		a.mu.Lock()
		a.backlog = next
		a.mu.Unlock()
	}
}

// Backlog returns the last observed runnable backlog of queue.
func (a *Admission) Backlog(queue string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.backlog[queue]
}

// Admit decides whether a new run may be started on queue. On success the
// caller must call release when its start transaction is done.
func (a *Admission) Admit(ctx context.Context, queue string) (release func(), err error) {
	noop := func() {}
	if a == nil {
		return noop, nil
	}
	if a.MaxBacklog > 0 {
		if n := a.Backlog(queue); n >= a.MaxBacklog {
			return nil, fmt.Errorf("%w: queue %q has %d runnable tasks waiting (limit %d); retry later", ErrOverloaded, queue, n, a.MaxBacklog)
		}
	}
	if a.slots == nil {
		return noop, nil
	}
	t := time.NewTimer(a.SlotWait)
	defer t.Stop()
	select {
	case a.slots <- struct{}{}:
		return func() { <-a.slots }, nil
	case <-t.C:
		return nil, fmt.Errorf("%w: %d starts already in progress; retry later", ErrOverloaded, a.MaxConcurrentStarts)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
