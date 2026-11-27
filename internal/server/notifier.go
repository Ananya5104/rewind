package server

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Notifier turns Postgres NOTIFY messages on channel "rewind_tasks" into
// in-process wake-ups for long-polling PollTask calls. It holds one dedicated
// connection (LISTEN needs a session) and reconnects if Postgres restarts.
//
// Notifications are only a latency optimisation: a missed one costs at most
// the PollTask fallback interval, never correctness.
type Notifier struct {
	url string
	log *slog.Logger

	mu       sync.Mutex
	waiters  map[string]chan struct{} // per queue; closed (and replaced) on notify
	received atomic.Int64             // notifications received (tests use it)
}

// Received reports how many notifications have arrived since start.
func (n *Notifier) Received() int64 { return n.received.Load() }

// NewNotifier returns a Notifier for the database at url.
func NewNotifier(url string, log *slog.Logger) *Notifier {
	return &Notifier{url: url, log: log, waiters: map[string]chan struct{}{}}
}

// Wait returns a channel that is closed at the next notification for queue.
// Callers must obtain the channel before checking for work, so that a
// notification arriving in between is not missed.
func (n *Notifier) Wait(queue string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	ch, ok := n.waiters[queue]
	if !ok {
		ch = make(chan struct{})
		n.waiters[queue] = ch
	}
	return ch
}

func (n *Notifier) wake(queue string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ch, ok := n.waiters[queue]; ok {
		close(ch)
		delete(n.waiters, queue)
	}
}

func (n *Notifier) wakeAll() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for q, ch := range n.waiters {
		close(ch)
		delete(n.waiters, q)
	}
}

// Run listens until ctx is cancelled, reconnecting with a delay on errors.
func (n *Notifier) Run(ctx context.Context) {
	for ctx.Err() == nil {
		err := n.listen(ctx)
		if ctx.Err() != nil {
			return
		}
		n.log.Warn("notifier disconnected; reconnecting", "err", err)
		n.wakeAll() // anything may have happened while we were deaf
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func (n *Notifier) listen(ctx context.Context) error {
	// Parse with the pool parser so pool-only URL parameters (pool_max_conns,
	// ...) are understood and stripped; a plain pgx.Connect would send them
	// to Postgres as unknown settings and fail (bug B-5 in DECISIONS.md).
	cfg, err := pgxpool.ParseConfig(n.url)
	if err != nil {
		return err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `LISTEN rewind_tasks`); err != nil {
		return err
	}
	n.wakeAll()
	for {
		note, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		n.received.Add(1)
		n.wake(note.Payload)
	}
}
