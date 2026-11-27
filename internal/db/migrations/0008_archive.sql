-- Step 6: archiving finished runs.
--
-- Finished runs (with their events, signals and task rows) older than a
-- cutoff are moved to archive tables, keeping the hot tables — the ones every
-- poll, append and claim touches — proportional to live work rather than to
-- all history. Archived runs stay readable (the API falls back to them).

CREATE TABLE archived_runs (LIKE workflow_runs INCLUDING DEFAULTS);
ALTER TABLE archived_runs ADD COLUMN archived_at timestamptz NOT NULL DEFAULT now();
ALTER TABLE archived_runs ADD PRIMARY KEY (id);
CREATE INDEX archived_runs_completed_idx ON archived_runs (completed_at);

CREATE TABLE archived_events (LIKE workflow_events INCLUDING DEFAULTS);
ALTER TABLE archived_events ADD PRIMARY KEY (run_id, seq);

CREATE TABLE archived_signals (LIKE workflow_signals INCLUDING DEFAULTS);
ALTER TABLE archived_signals ADD PRIMARY KEY (id);
CREATE INDEX archived_signals_run_idx ON archived_signals (run_id);

-- A fork may outlive its archived source run, so lineage is no longer a
-- foreign key (the source is still found in archived_runs).
ALTER TABLE workflow_runs DROP CONSTRAINT workflow_runs_forked_from_fkey;

-- Archiving scans finished runs by completion time.
CREATE INDEX workflow_runs_finished_idx ON workflow_runs (completed_at) WHERE status <> 'running';
