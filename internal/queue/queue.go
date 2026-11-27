// Package queue is a Postgres-backed job queue with leases, retries with
// exponential backoff, and a dead-letter table.
//
// The core idea: a worker "claims" a job by setting a lease on it (an owner, a
// fencing token, and an expiry time) inside a transaction that locks the row
// with SELECT ... FOR UPDATE SKIP LOCKED. Concurrent claimers skip rows that
// someone else is in the middle of claiming, so no two workers get the same
// job, and nobody waits on anybody else's lock. If a worker dies, its lease
// simply expires and the job becomes claimable again.
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrLeaseLost is returned when a worker tries to finish a job whose lease it
// no longer holds: the lease expired and another worker claimed the job, or
// the job was already finished. The caller must drop the job without side
// effects of its own; the current lease holder owns it now.
var ErrLeaseLost = errors.New("queue: lease lost")

// Job is a claimed job. LeaseToken is the fencing token for this claim.
type Job struct {
	ID             int64
	Queue          string
	Payload        json.RawMessage
	Attempts       int // including the current one
	MaxAttempts    int
	LeaseOwner     string
	LeaseToken     int64
	ClaimedAt      time.Time // database clock
	LeaseExpiresAt time.Time // database clock
}

// Backoff computes the delay before retry number n (n = 1 is the first retry).
// The delay doubles each time from Base up to Max. With Jitter, the delay is
// drawn uniformly from [d/2, d] ("equal jitter") so that many jobs failing at
// the same moment do not all retry at the same moment.
type Backoff struct {
	Base   time.Duration
	Max    time.Duration
	Jitter bool
}

// DefaultBackoff is used when a Queue is created without one.
var DefaultBackoff = Backoff{Base: time.Second, Max: 5 * time.Minute, Jitter: true}

// Delay returns the delay before retry n. rnd returns a value in [0, 1).
func (b Backoff) Delay(n int, rnd func() float64) time.Duration {
	if n < 1 {
		n = 1
	}
	d := float64(b.Base) * math.Pow(2, float64(n-1))
	if d > float64(b.Max) || math.IsInf(d, 1) {
		d = float64(b.Max)
	}
	if b.Jitter {
		d = d/2 + rnd()*d/2
	}
	return time.Duration(d)
}

// Queue is a handle on the jobs tables.
type Queue struct {
	pool    *pgxpool.Pool
	backoff Backoff
	rnd     func() float64
}

// New returns a Queue using the given backoff policy for retries.
func New(pool *pgxpool.Pool, backoff Backoff) *Queue {
	if backoff.Base <= 0 {
		backoff = DefaultBackoff
	}
	if backoff.Max < backoff.Base {
		backoff.Max = backoff.Base
	}
	return &Queue{pool: pool, backoff: backoff, rnd: rand.Float64}
}

// EnqueueOptions tunes a single job.
type EnqueueOptions struct {
	MaxAttempts int           // total attempts before dead-lettering; default 5
	Delay       time.Duration // do not run before now()+Delay
}

// Enqueue inserts a job and returns its id. payload is marshalled to JSON.
func (q *Queue) Enqueue(ctx context.Context, queue string, payload any, opts EnqueueOptions) (int64, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("marshal payload: %w", err)
	}
	if opts.MaxAttempts == 0 {
		opts.MaxAttempts = 5
	}
	var id int64
	err = q.pool.QueryRow(ctx, `
		INSERT INTO jobs (queue, payload, max_attempts, run_at)
		VALUES ($1, $2, $3, now() + $4 * interval '1 microsecond')
		RETURNING id`,
		queue, body, opts.MaxAttempts, opts.Delay.Microseconds()).Scan(&id)
	return id, err
}

// Claim leases up to limit jobs from queue for owner. A job is claimable when
// it is pending and due, or when it is running but its lease has expired (its
// worker crashed or hung). Every claim counts as an attempt and gets a new,
// strictly larger fencing token.
//
// A job whose lease has expired after its final attempt is moved to the
// dead-letter table instead of being handed out again; otherwise a job that
// always crashes its worker would be retried forever.
func (q *Queue) Claim(ctx context.Context, queue, owner string, lease time.Duration, limit int) ([]Job, error) {
	tx, err := q.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// Lock candidate rows. SKIP LOCKED makes concurrent claimers pass over rows
	// another transaction has locked instead of blocking on them; those rows
	// are being claimed (or completed) by someone else right now.
	//
	// Two separate queries, each an ordered index scan that stops after
	// `limit` unlocked rows: first jobs whose lease expired (their worker
	// died), then due pending jobs. An earlier version used one query with
	// "(pending AND due) OR (running AND expired)"; Postgres planned it as a
	// bitmap scan of BOTH sets plus a sort, so every claim read the whole
	// backlog — the second bottleneck in docs/steps/step-6.md.
	var claimIDs, deadIDs []int64
	scan := func(sql string, n int) error {
		rows, err := tx.Query(ctx, sql, queue, n)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			var status string
			var attempts, maxAttempts int
			if err := rows.Scan(&id, &status, &attempts, &maxAttempts); err != nil {
				return err
			}
			if status == "running" && attempts >= maxAttempts {
				deadIDs = append(deadIDs, id)
			} else {
				claimIDs = append(claimIDs, id)
			}
		}
		return rows.Err()
	}
	if err := scan(`
		SELECT id, status, attempts, max_attempts FROM jobs
		WHERE queue = $1 AND status = 'running' AND lease_expires_at <= now()
		ORDER BY lease_expires_at
		LIMIT $2
		FOR UPDATE SKIP LOCKED`, limit); err != nil {
		return nil, err
	}
	if remaining := limit - len(claimIDs) - len(deadIDs); remaining > 0 {
		if err := scan(`
			SELECT id, status, attempts, max_attempts FROM jobs
			WHERE queue = $1 AND status = 'pending' AND run_at <= now()
			ORDER BY run_at, id
			LIMIT $2
			FOR UPDATE SKIP LOCKED`, remaining); err != nil {
			return nil, err
		}
	}

	if len(deadIDs) > 0 {
		if err := moveToDeadLetter(ctx, tx, deadIDs,
			"lease expired on final attempt (worker crashed, hung, or was too slow)"); err != nil {
			return nil, err
		}
	}

	var jobs []Job
	if len(claimIDs) > 0 {
		rows, err := tx.Query(ctx, `
			UPDATE jobs SET
				status = 'running',
				attempts = attempts + 1,
				lease_owner = $2,
				lease_token = nextval('lease_token_seq'),
				lease_expires_at = now() + $3 * interval '1 microsecond',
				wake = false,
				updated_at = now()
			WHERE id = ANY($1)
			RETURNING id, queue, payload, attempts, max_attempts, lease_owner,
			          lease_token, now(), lease_expires_at`,
			claimIDs, owner, lease.Microseconds())
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var j Job
			if err := rows.Scan(&j.ID, &j.Queue, &j.Payload, &j.Attempts, &j.MaxAttempts,
				&j.LeaseOwner, &j.LeaseToken, &j.ClaimedAt, &j.LeaseExpiresAt); err != nil {
				rows.Close()
				return nil, err
			}
			jobs = append(jobs, j)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return jobs, nil
}

// DBTX is satisfied by a pool, a connection and a transaction, so the
// *With functions below can run inside a caller's transaction (the workflow
// engine finishes a task in the same transaction that appends to history).
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// EnqueueKeyed inserts a job identified by a unique key (the workflow engine
// uses one job row per workflow run, keyed by run id). It fails with a unique
// violation if a job with that key already exists.
func EnqueueKeyed(ctx context.Context, db DBTX, queue, key string, payload any, opts EnqueueOptions) (int64, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("marshal payload: %w", err)
	}
	if opts.MaxAttempts == 0 {
		opts.MaxAttempts = 5
	}
	var id int64
	err = db.QueryRow(ctx, `
		INSERT INTO jobs (queue, key, payload, max_attempts, run_at)
		VALUES ($1, $2, $3, $4, now() + $5 * interval '1 microsecond')
		RETURNING id`,
		queue, key, body, opts.MaxAttempts, opts.Delay.Microseconds()).Scan(&id)
	return id, err
}

// RescheduleWith releases the lease and makes the job claimable again at
// runAt (database time), or immediately if someone set the job's wake flag
// while it was running (see Wake). Unlike Fail it is not a failure: the attempt counter
// is reset, because the job did its work and simply has more to do later.
// Fenced like Complete.
func RescheduleWith(ctx context.Context, db DBTX, job Job, runAt time.Time) error {
	tag, err := db.Exec(ctx, `
		UPDATE jobs SET status = 'pending', attempts = 0, lease_owner = NULL, lease_expires_at = NULL,
			run_at = CASE WHEN wake THEN now() ELSE $3 END, wake = false,
			last_error = NULL, updated_at = now()
		WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
		job.ID, job.LeaseToken, runAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// ExtendLease is a heartbeat: it pushes the lease deadline to now()+lease if
// the caller still holds the lease, and returns the new deadline. A worker
// that gets ErrLeaseLost must stop working on the job.
func ExtendLease(ctx context.Context, db DBTX, job Job, lease time.Duration) (time.Time, error) {
	var until time.Time
	err := db.QueryRow(ctx, `
		UPDATE jobs SET lease_expires_at = now() + $3 * interval '1 microsecond', updated_at = now()
		WHERE id = $1 AND lease_token = $2 AND status = 'running'
		RETURNING lease_expires_at`, job.ID, job.LeaseToken, lease.Microseconds()).Scan(&until)
	if errors.Is(err, pgx.ErrNoRows) {
		return until, ErrLeaseLost
	}
	return until, err
}

// LockLease locks the job row for the rest of the caller's transaction and
// checks that the caller still holds the lease. While the lock is held nobody
// can claim the job (Claim skips locked rows), so every write the caller makes
// in the same transaction is protected by the fencing token: either the
// transaction commits while the lease is ours, or it is rejected.
func LockLease(ctx context.Context, tx DBTX, job Job) error {
	var one int
	err := tx.QueryRow(ctx, `
		SELECT 1 FROM jobs WHERE id = $1 AND lease_token = $2 AND status = 'running'
		FOR NO KEY UPDATE`, job.ID, job.LeaseToken).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}
	return err
}

// WakeKeyed makes the keyed job run as soon as possible: a pending job becomes
// due now; a running job gets its wake flag set so that rescheduling it later
// makes it due now. Finished jobs are not touched.
func WakeKeyed(ctx context.Context, db DBTX, key string) error {
	_, err := db.Exec(ctx, `
		UPDATE jobs SET
			run_at = CASE WHEN status = 'pending' THEN LEAST(run_at, now()) ELSE run_at END,
			wake = (status = 'running'),
			updated_at = now()
		WHERE key = $1 AND status <> 'done'`, key)
	return err
}

// Complete marks the job done. It succeeds only if the caller still holds the
// lease (same fencing token, still running); otherwise it returns ErrLeaseLost.
func (q *Queue) Complete(ctx context.Context, job Job) error {
	return CompleteWith(ctx, q.pool, job)
}

// CompleteWith is Complete on an arbitrary connection or transaction.
func CompleteWith(ctx context.Context, db DBTX, job Job) error {
	tag, err := db.Exec(ctx, `
		UPDATE jobs SET status = 'done', lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
		job.ID, job.LeaseToken)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Fail records a failed attempt. If attempts remain, the job goes back to
// pending with a backoff delay; otherwise it is moved to the dead-letter
// table. dead reports which happened. Like Complete, it is fenced.
func (q *Queue) Fail(ctx context.Context, job Job, cause error) (dead bool, err error) {
	msg := "unknown error"
	if cause != nil {
		msg = cause.Error()
	}
	tx, err := q.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var attempts, maxAttempts int
	err = tx.QueryRow(ctx, `
		SELECT attempts, max_attempts FROM jobs
		WHERE id = $1 AND lease_token = $2 AND status = 'running'
		FOR UPDATE`, job.ID, job.LeaseToken).Scan(&attempts, &maxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrLeaseLost
	}
	if err != nil {
		return false, err
	}

	if attempts >= maxAttempts {
		if err := moveToDeadLetter(ctx, tx, []int64{job.ID}, msg); err != nil {
			return false, err
		}
		return true, tx.Commit(ctx)
	}

	delay := q.backoff.Delay(attempts, q.rnd)
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
			last_error = $2, run_at = now() + $3 * interval '1 microsecond', updated_at = now()
		WHERE id = $1`, job.ID, msg, delay.Microseconds()); err != nil {
		return false, err
	}
	return false, tx.Commit(ctx)
}

func moveToDeadLetter(ctx context.Context, tx pgx.Tx, ids []int64, reason string) error {
	_, err := tx.Exec(ctx, `
		WITH gone AS (DELETE FROM jobs WHERE id = ANY($1) RETURNING *)
		INSERT INTO dead_jobs (id, queue, payload, attempts, max_attempts, last_error, created_at)
		SELECT id, queue, payload, attempts, max_attempts, $2, created_at FROM gone`, ids, reason)
	return err
}
