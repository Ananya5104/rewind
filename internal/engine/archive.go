package engine

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// ArchiveRuns moves up to batch finished runs (completed, failed or
// cancelled before now - olderThan) and everything that belongs to them —
// events, signals, the task row — out of the hot tables into the archive
// tables, in one transaction. It returns how many runs were moved. Call it in
// a loop until it returns 0.
//
// Running runs are never touched. Rows are locked with SKIP LOCKED so
// concurrent archivers (several server replicas) split the work.
func (s *Store) ArchiveRuns(ctx context.Context, olderThan time.Duration, batch int) (int, error) {
	if batch <= 0 {
		batch = 1000
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	// The history trigger allows DELETE only inside an archiving transaction.
	if _, err := tx.Exec(ctx, `SET LOCAL rewind.archiving = 'on'`); err != nil {
		return 0, err
	}
	var n int
	err = tx.QueryRow(ctx, `
		WITH victims AS (
		    SELECT id FROM workflow_runs
		    WHERE status <> 'running' AND completed_at < now() - $1 * interval '1 microsecond'
		    ORDER BY completed_at LIMIT $2
		    FOR UPDATE SKIP LOCKED
		), ev AS (
		    DELETE FROM workflow_events e USING victims v WHERE e.run_id = v.id RETURNING e.*
		), ev_in AS (
		    INSERT INTO archived_events SELECT * FROM ev
		), sig AS (
		    DELETE FROM workflow_signals g USING victims v WHERE g.run_id = v.id RETURNING g.*
		), sig_in AS (
		    INSERT INTO archived_signals SELECT * FROM sig
		), task AS (
		    DELETE FROM jobs j USING victims v WHERE j.key = 'run:' || v.id
		), runs AS (
		    DELETE FROM workflow_runs r USING victims v WHERE r.id = v.id RETURNING r.*
		), moved AS (
		    INSERT INTO archived_runs SELECT r.*, now() FROM runs r RETURNING 1
		)
		SELECT count(*) FROM moved`, olderThan.Microseconds(), batch).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, tx.Commit(ctx)
}

// getArchivedRun reads a run from the archive (used when it is no longer in
// the hot table).
func (s *Store) getArchivedRun(ctx context.Context, id string) (Run, error) {
	r, err := scanRun(s.pool.QueryRow(ctx, `SELECT `+runColumns+` FROM archived_runs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrRunNotFound
	}
	r.Archived = err == nil
	return r, err
}
