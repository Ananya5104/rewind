package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"rewind/internal/queue"
)

// Run is a row of workflow_runs.
type Run struct {
	ID              string          `json:"id"`
	WorkflowType    string          `json:"workflow_type"`
	TaskQueue       string          `json:"task_queue"`
	Input           json.RawMessage `json:"input"`
	Status          string          `json:"status"`
	Result          json.RawMessage `json:"result,omitempty"`
	Error           string          `json:"error,omitempty"`
	CancelRequested bool            `json:"cancel_requested"`
	CancelReason    string          `json:"cancel_reason,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
	CompletedAt     *time.Time      `json:"completed_at,omitempty"`
	ForkedFrom      string          `json:"forked_from,omitempty"`
	ForkedAtCommand *int            `json:"forked_at_command,omitempty"`
	// Archived is true for a finished run that was moved to the archive
	// tables (read-only from then on).
	Archived bool `json:"archived,omitempty"`
}

// Run statuses.
const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

var (
	// ErrRunExists is returned by Start when a run with the requested id exists.
	ErrRunExists = errors.New("engine: workflow run already exists")
	// ErrRunNotFound is returned when a run id is unknown.
	ErrRunNotFound = errors.New("engine: workflow run not found")
	// ErrRunFinished is returned when signalling or cancelling a finished run.
	ErrRunFinished = errors.New("engine: workflow run already finished")
	// ErrHistoryConflict means another writer appended an event with the
	// sequence number this writer expected to use: its view is stale.
	ErrHistoryConflict = errors.New("engine: history conflict (concurrent append)")
)

// Store is the Postgres persistence layer for runs and their histories.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore wraps a pool.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Pool exposes the underlying pool (used by tests and tools).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// taskMaxAttempts bounds how often a run's task may fail or crash in a row
// (panics, database errors, lease expiries) before it is dead-lettered. Normal
// rescheduling resets the counter.
const taskMaxAttempts = 10

// CreateRun inserts the run, its WorkflowStarted event, and its task, in one
// transaction: either the run exists and will be executed, or nothing happened.
func (s *Store) CreateRun(ctx context.Context, id, workflowType, taskQueue string, input json.RawMessage) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	tag, err := tx.Exec(ctx, `
		INSERT INTO workflow_runs (id, workflow_type, task_queue, input)
		VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING`, id, workflowType, taskQueue, input)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrRunExists
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO workflow_events (run_id, seq, type, payload) VALUES ($1, 1, $2, $3)`,
		id, EventWorkflowStarted, mustJSON(WorkflowStartedPayload{Input: input})); err != nil {
		return err
	}
	if _, err := queue.EnqueueKeyed(ctx, tx, taskQueue, taskKey(id), map[string]string{"run_id": id},
		queue.EnqueueOptions{MaxAttempts: taskMaxAttempts}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func taskKey(runID string) string { return "run:" + runID }

const runColumns = `id, workflow_type, task_queue, input, status, result, coalesce(error, ''),
	cancel_requested, coalesce(cancel_reason, ''), created_at, updated_at, completed_at,
	coalesce(forked_from, ''), forked_at_command`

func scanRun(row pgx.Row) (Run, error) {
	var r Run
	err := row.Scan(&r.ID, &r.WorkflowType, &r.TaskQueue, &r.Input, &r.Status, &r.Result, &r.Error,
		&r.CancelRequested, &r.CancelReason, &r.CreatedAt, &r.UpdatedAt, &r.CompletedAt,
		&r.ForkedFrom, &r.ForkedAtCommand)
	return r, err
}

// GetRun loads one run, from the archive if it has been archived.
func (s *Store) GetRun(ctx context.Context, id string) (Run, error) {
	r, err := scanRun(s.pool.QueryRow(ctx, `SELECT `+runColumns+` FROM workflow_runs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return s.getArchivedRun(ctx, id)
	}
	return r, err
}

// History returns a run's events in order (from the archive if the run has
// been archived).
func (s *Store) History(ctx context.Context, runID string) ([]Event, error) {
	evs, err := s.history(ctx, "workflow_events", runID)
	if err != nil || len(evs) > 0 {
		return evs, err
	}
	return s.history(ctx, "archived_events", runID)
}

func (s *Store) history(ctx context.Context, table, runID string) ([]Event, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT seq, type, command_id, coalesce(name, ''), payload, lease_token, created_at,
		       source_run_id, source_seq, edited
		FROM `+table+` WHERE run_id = $1 ORDER BY seq`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.Seq, &e.Type, &e.CommandID, &e.Name, &e.Payload, &e.LeaseToken, &e.CreatedAt,
			&e.SourceRunID, &e.SourceSeq, &e.Edited); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// now returns the database clock. All timer and retry deadlines use it.
func (s *Store) now(ctx context.Context) (time.Time, error) {
	var t time.Time
	err := s.pool.QueryRow(ctx, `SELECT now()`).Scan(&t)
	return t, err
}

// appendEvent writes ev as event number ev.Seq of the run, within tx.
//
// Fencing: before writing, it locks the run's task row and checks that job's
// lease token is still the current one (queue.LockLease). A worker that lost
// its lease — frozen, partitioned, or just slow — gets ErrLeaseLost and its
// write is rolled back, even if no newer event has been written yet.
func appendEvent(ctx context.Context, tx pgx.Tx, runID string, job queue.Job, ev *Event) error {
	if err := queue.LockLease(ctx, tx, job); err != nil {
		return err
	}
	err := tx.QueryRow(ctx, `
		INSERT INTO workflow_events (run_id, seq, type, command_id, name, payload, lease_token)
		VALUES ($1, $2, $3, $4, nullif($5, ''), $6, $7)
		RETURNING created_at`,
		runID, ev.Seq, ev.Type, ev.CommandID, ev.Name, ev.Payload, job.LeaseToken).Scan(&ev.CreatedAt)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation on (run_id, seq)
		return ErrHistoryConflict
	}
	ev.LeaseToken = &job.LeaseToken
	return err
}

// writeCtx detaches a write from the task's cancellation (the task context is
// cancelled when a heartbeat notices the lease is gone or a cancel request
// arrives) but keeps a deadline. Whether a write is allowed is decided by the
// fencing check in the database, not by what this worker believes.
func writeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
}

// inTx runs fn in a transaction on a write context derived from ctx (see
// writeCtx). fn must use the context it is given, not the caller's: the
// caller's may already be cancelled (bug B-3 in DECISIONS.md).
func (s *Store) inTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	ctx, cancel := writeCtx(ctx)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := fn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Append durably records one event for the run whose task job holds.
//
// It is idempotent for retries by the same task: if event ev.Seq already
// exists and was written with this task's lease token, the earlier attempt
// committed (its response was lost, e.g. the server restarted) and Append
// reports success. Lease tokens are unique per claim, so an event carrying our
// token at this position can only be our own write.
func (s *Store) Append(ctx context.Context, runID string, job queue.Job, ev *Event) error {
	err := s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error { return appendEvent(ctx, tx, runID, job, ev) })
	if !errors.Is(err, ErrHistoryConflict) {
		return err
	}
	wctx, cancel := writeCtx(ctx)
	defer cancel()
	var token *int64
	var typ string
	var created time.Time
	if qerr := s.pool.QueryRow(wctx, `
		SELECT lease_token, type, created_at FROM workflow_events WHERE run_id = $1 AND seq = $2`,
		runID, ev.Seq).Scan(&token, &typ, &created); qerr != nil {
		return err
	}
	if token != nil && *token == job.LeaseToken && typ == string(ev.Type) {
		ev.LeaseToken, ev.CreatedAt = token, created
		return nil
	}
	return err
}

// FinishRun appends the terminal event, sets the run's final status, and marks
// its task done, atomically.
func (s *Store) FinishRun(ctx context.Context, runID string, job queue.Job, ev *Event, status string, result json.RawMessage, errMsg string) error {
	return s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := appendEvent(ctx, tx, runID, job, ev); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE workflow_runs SET status = $2, result = $3, error = nullif($4, ''),
				updated_at = now(), completed_at = clock_timestamp()
			WHERE id = $1`, runID, status, result, errMsg); err != nil {
			return err
		}
		return queue.CompleteWith(ctx, tx, job)
	})
}

// Suspend releases the run's task until wakeAt (database time).
func (s *Store) Suspend(ctx context.Context, runID string, job queue.Job, wakeAt time.Time) error {
	return s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE workflow_runs SET error = NULL, updated_at = now() WHERE id = $1`, runID); err != nil {
			return err
		}
		return queue.RescheduleWith(ctx, tx, job, wakeAt)
	})
}

// RecordTaskError stores the latest task-level error on a running run so that
// operators can see why it is not making progress.
func (s *Store) RecordTaskError(ctx context.Context, runID, msg string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE workflow_runs SET error = $2, updated_at = now() WHERE id = $1 AND status = 'running'`, runID, msg)
	if err != nil {
		return fmt.Errorf("record task error: %w", err)
	}
	return nil
}

// lockRunningRun locks a run row and checks it is still running.
func lockRunningRun(ctx context.Context, tx pgx.Tx, runID string) error {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM workflow_runs WHERE id = $1 FOR UPDATE`, runID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrRunNotFound
	}
	if err != nil {
		return err
	}
	if status != StatusRunning {
		return ErrRunFinished
	}
	return nil
}

// SendSignal puts a signal in the run's inbox and wakes the run. The signal
// enters history when the workflow code next waits for a signal of that name.
func (s *Store) SendSignal(ctx context.Context, runID, name string, payload json.RawMessage) error {
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	return s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := lockRunningRun(ctx, tx, runID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO workflow_signals (run_id, name, payload) VALUES ($1, $2, $3)`,
			runID, name, payload); err != nil {
			return err
		}
		return queue.WakeKeyed(ctx, tx, taskKey(runID))
	})
}

// RequestCancel asks a run to stop. The worker executing the run notices at
// its next heartbeat or command boundary; a waiting run is woken to notice.
func (s *Store) RequestCancel(ctx context.Context, runID, reason string) error {
	return s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := lockRunningRun(ctx, tx, runID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE workflow_runs SET cancel_requested = true, cancel_reason = $2, updated_at = now()
			WHERE id = $1`, runID, reason); err != nil {
			return err
		}
		return queue.WakeKeyed(ctx, tx, taskKey(runID))
	})
}

// ConsumeSignal is consumeSignal for the gRPC server.
func (s *Store) ConsumeSignal(ctx context.Context, runID string, job queue.Job, name string, ev *Event) (bool, error) {
	return s.consumeSignal(ctx, runID, job, name, ev)
}

// consumeSignal delivers the oldest undelivered signal called name into the
// run's history as event ev (a SignalReceived for the waiting command). The
// append and the "consumed" mark happen in one fenced transaction, so a signal
// is delivered exactly once. found=false means the inbox has no such signal.
func (s *Store) consumeSignal(ctx context.Context, runID string, job queue.Job, name string, ev *Event) (bool, error) {
	found := false
	err := s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := queue.LockLease(ctx, tx, job); err != nil {
			return err
		}
		// Idempotent retry (bug B-6): if event ev.Seq already exists and this
		// task wrote it, an earlier attempt of this same call committed and
		// its response was lost. Return that delivery instead of looking in
		// the inbox again (where the signal is already marked consumed).
		var exType string
		var exCmd *int
		var exPayload json.RawMessage
		var exToken *int64
		var exCreated time.Time
		err := tx.QueryRow(ctx, `
			SELECT type, command_id, payload, lease_token, created_at FROM workflow_events
			WHERE run_id = $1 AND seq = $2`, runID, ev.Seq).Scan(&exType, &exCmd, &exPayload, &exToken, &exCreated)
		if err == nil {
			if exToken != nil && *exToken == job.LeaseToken && exType == string(EventSignalReceived) &&
				exCmd != nil && ev.CommandID != nil && *exCmd == *ev.CommandID {
				ev.Payload, ev.LeaseToken, ev.CreatedAt = exPayload, exToken, exCreated
				found = true
				return nil
			}
			return ErrHistoryConflict
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		var id int64
		var payload json.RawMessage
		err = tx.QueryRow(ctx, `
			SELECT id, payload FROM workflow_signals
			WHERE run_id = $1 AND name = $2 AND consumed_seq IS NULL
			ORDER BY id LIMIT 1 FOR UPDATE`, runID, name).Scan(&id, &payload)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		ev.Payload = mustJSON(SignalReceivedPayload{SignalID: id, Value: payload})
		if err := appendEvent(ctx, tx, runID, job, ev); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE workflow_signals SET consumed_seq = $2 WHERE id = $1`, id, ev.Seq); err != nil {
			return err
		}
		found = true
		return nil
	})
	return found && err == nil, err
}

// Heartbeat is heartbeat for the gRPC server.
func (s *Store) Heartbeat(ctx context.Context, runID string, job queue.Job, lease time.Duration) (bool, error) {
	return s.heartbeat(ctx, runID, job, lease)
}

// ListRuns returns runs, newest first, optionally filtered.
func (s *Store) ListRuns(ctx context.Context, status, workflowType string, limit int) ([]Run, error) {
	if limit <= 0 || limit > 1000 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `SELECT `+runColumns+` FROM workflow_runs
		WHERE ($1 = '' OR status = $1) AND ($2 = '' OR workflow_type = $2)
		ORDER BY created_at DESC, id LIMIT $3`, status, workflowType, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// NeverWake is the wake time used for runs waiting only for a signal.
func NeverWake() time.Time { return neverWake }

// heartbeat extends the task lease and reports whether cancellation of the
// run has been requested.
func (s *Store) heartbeat(ctx context.Context, runID string, job queue.Job, lease time.Duration) (cancelRequested bool, err error) {
	if _, err := queue.ExtendLease(ctx, s.pool, job, lease); err != nil {
		return false, err
	}
	err = s.pool.QueryRow(ctx, `SELECT cancel_requested FROM workflow_runs WHERE id = $1`, runID).Scan(&cancelRequested)
	return cancelRequested, err
}
