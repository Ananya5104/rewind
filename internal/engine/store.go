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
	ID           string          `json:"id"`
	WorkflowType string          `json:"workflow_type"`
	TaskQueue    string          `json:"task_queue"`
	Input        json.RawMessage `json:"input"`
	Status       string          `json:"status"`
	Result       json.RawMessage `json:"result,omitempty"`
	Error        string          `json:"error,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
	CompletedAt  *time.Time      `json:"completed_at,omitempty"`
}

// Run statuses.
const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
)

// ErrRunExists is returned by Start when a run with the requested id exists.
var ErrRunExists = errors.New("engine: workflow run already exists")

// ErrRunNotFound is returned when a run id is unknown.
var ErrRunNotFound = errors.New("engine: workflow run not found")

// ErrHistoryConflict means another writer appended an event with the sequence
// number this writer expected to use. The writer's view of history is stale.
var ErrHistoryConflict = errors.New("engine: history conflict (concurrent append)")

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

// GetRun loads one run.
func (s *Store) GetRun(ctx context.Context, id string) (Run, error) {
	var r Run
	err := s.pool.QueryRow(ctx, `
		SELECT id, workflow_type, task_queue, input, status, result, coalesce(error, ''),
		       created_at, updated_at, completed_at
		FROM workflow_runs WHERE id = $1`, id).Scan(
		&r.ID, &r.WorkflowType, &r.TaskQueue, &r.Input, &r.Status, &r.Result, &r.Error,
		&r.CreatedAt, &r.UpdatedAt, &r.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrRunNotFound
	}
	return r, err
}

// History returns a run's events in order.
func (s *Store) History(ctx context.Context, runID string) ([]Event, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT seq, type, command_id, coalesce(name, ''), payload, lease_token, created_at
		FROM workflow_events WHERE run_id = $1 ORDER BY seq`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.Seq, &e.Type, &e.CommandID, &e.Name, &e.Payload, &e.LeaseToken, &e.CreatedAt); err != nil {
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
func appendEvent(ctx context.Context, tx pgx.Tx, runID string, job queue.Job, ev *Event) error {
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

// Append durably records one event for the run whose task job holds.
func (s *Store) Append(ctx context.Context, runID string, job queue.Job, ev *Event) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := appendEvent(ctx, tx, runID, job, ev); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// FinishRun appends the terminal event, sets the run's final status, and marks
// its task done, atomically.
func (s *Store) FinishRun(ctx context.Context, runID string, job queue.Job, ev *Event, status string, result json.RawMessage, errMsg string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := appendEvent(ctx, tx, runID, job, ev); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE workflow_runs SET status = $2, result = $3, error = nullif($4, ''),
			updated_at = now(), completed_at = now()
		WHERE id = $1`, runID, status, result, errMsg); err != nil {
		return err
	}
	if err := queue.CompleteWith(ctx, tx, job); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Suspend releases the run's task until wakeAt (database time).
func (s *Store) Suspend(ctx context.Context, runID string, job queue.Job, wakeAt time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if _, err := tx.Exec(ctx, `UPDATE workflow_runs SET error = NULL, updated_at = now() WHERE id = $1`, runID); err != nil {
		return err
	}
	if err := queue.RescheduleWith(ctx, tx, job, wakeAt); err != nil {
		return err
	}
	return tx.Commit(ctx)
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
