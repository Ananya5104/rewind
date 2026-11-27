package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Notifier wakes long-polling PollTask calls when tasks become runnable.
//
// Two paths:
//
//   - In-process: an operation on this server that makes a task runnable
//     (start, signal, cancel, fork, a task giving its run back) calls
//     Publish(queue), which immediately wakes ONE waiting poll on that queue —
//     one new task, one poller; no thundering herd.
//   - Across servers: Publish also marks the queue "dirty"; a background loop
//     sends at most one NOTIFY per dirty queue per FlushInterval, from its own
//     short transaction. Other servers LISTEN and wake their pollers.
//
// History: Step 3 sent a NOTIFY from a trigger inside every transaction that
// made a job runnable. Postgres serialises the commit of every notifying
// transaction (a database-wide lock held through the WAL flush), and that was
// the first thing to break under load (docs/steps/step-6.md).
//
// Wake-ups are only a latency optimisation; PollTask also re-checks on a
// timer, so a lost wake-up costs latency, never correctness.
type Notifier struct {
	url string
	log *slog.Logger
	id  string // this server's id; its own NOTIFYs are ignored on receipt

	// FlushInterval bounds cross-server NOTIFY traffic per queue.
	FlushInterval time.Duration

	mu      sync.Mutex
	waiters map[string][]chan struct{} // FIFO of waiting polls per queue
	dirty   map[string]bool

	received atomic.Int64 // NOTIFYs received from other servers
	sent     atomic.Int64 // NOTIFYs sent
}

// NewNotifier returns a Notifier for the database at url.
func NewNotifier(url string, log *slog.Logger) *Notifier {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return &Notifier{url: url, log: log, id: hex.EncodeToString(b[:]), FlushInterval: 50 * time.Millisecond,
		waiters: map[string][]chan struct{}{}, dirty: map[string]bool{}}
}

// Received reports how many notifications from other servers have arrived.
func (n *Notifier) Received() int64 { return n.received.Load() }

// Sent reports how many NOTIFYs this server has sent.
func (n *Notifier) Sent() int64 { return n.sent.Load() }

// Wait registers a waiting poll on queue. The returned channel receives a
// value when the poll should look for work; done must be called when the
// poll stops waiting. Register BEFORE checking for work, so a wake-up in
// between is not missed.
func (n *Notifier) Wait(queue string) (woken <-chan struct{}, done func()) {
	ch := make(chan struct{}, 1)
	n.mu.Lock()
	n.waiters[queue] = append(n.waiters[queue], ch)
	n.mu.Unlock()
	return ch, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		list := n.waiters[queue]
		for i, c := range list {
			if c == ch {
				n.waiters[queue] = append(list[:i], list[i+1:]...)
				break
			}
		}
	}
}

// wake wakes up to count waiters on queue (count < 0: all of them).
func (n *Notifier) wake(queue string, count int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	list := n.waiters[queue]
	if count < 0 || count > len(list) {
		count = len(list)
	}
	for _, ch := range list[:count] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	n.waiters[queue] = append([]chan struct{}(nil), list[count:]...)
}

func (n *Notifier) wakeEveryone() {
	n.mu.Lock()
	queues := make([]string, 0, len(n.waiters))
	for q := range n.waiters {
		queues = append(queues, q)
	}
	n.mu.Unlock()
	for _, q := range queues {
		n.wake(q, -1)
	}
}

// Publish announces that `tasks` tasks on queue became runnable now.
func (n *Notifier) Publish(queue string, tasks int) {
	n.wake(queue, tasks)
	n.mu.Lock()
	n.dirty[queue] = true
	n.mu.Unlock()
}

// Run listens for other servers' notifications and flushes this server's,
// until ctx is cancelled, reconnecting after errors.
func (n *Notifier) Run(ctx context.Context) {
	go n.flushLoop(ctx)
	for ctx.Err() == nil {
		err := n.listen(ctx)
		if ctx.Err() != nil {
			return
		}
		n.log.Warn("notifier disconnected; reconnecting", "err", err)
		n.wakeEveryone() // anything may have happened while we were deaf
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func (n *Notifier) connect(ctx context.Context) (*pgx.Conn, error) {
	// Parse with the pool parser so pool-only URL parameters (pool_max_conns,
	// ...) are understood and stripped (bug B-5 in DECISIONS.md).
	cfg, err := pgxpool.ParseConfig(n.url)
	if err != nil {
		return nil, err
	}
	return pgx.ConnectConfig(ctx, cfg.ConnConfig)
}

func (n *Notifier) listen(ctx context.Context) error {
	conn, err := n.connect(ctx)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `LISTEN rewind_tasks`); err != nil {
		return err
	}
	n.wakeEveryone()
	for {
		note, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		queue, from, _ := strings.Cut(note.Payload, "|")
		if from == n.id {
			continue // our own; local pollers were already woken
		}
		n.received.Add(1)
		n.wake(queue, -1) // unknown number of tasks: let every waiter look
	}
}

// flushLoop sends one NOTIFY per dirty queue per FlushInterval.
func (n *Notifier) flushLoop(ctx context.Context) {
	var conn *pgx.Conn
	defer func() {
		if conn != nil {
			conn.Close(context.Background())
		}
	}()
	t := time.NewTicker(n.FlushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n.mu.Lock()
		queues := make([]string, 0, len(n.dirty))
		for q := range n.dirty {
			queues = append(queues, q)
		}
		n.dirty = map[string]bool{}
		n.mu.Unlock()
		for _, q := range queues {
			if conn == nil {
				c, err := n.connect(ctx)
				if err != nil {
					break // try again next tick; local pollers were woken anyway
				}
				conn = c
			}
			if _, err := conn.Exec(ctx, `SELECT pg_notify('rewind_tasks', $1)`, q+"|"+n.id); err != nil {
				conn.Close(context.Background())
				conn = nil
				continue
			}
			n.sent.Add(1)
		}
	}
}
