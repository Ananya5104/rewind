-- Step 1: durable workflows.

-- A workflow run is driven by exactly one row in jobs (its "task"), keyed by
-- the run id. The row is claimed when the run has work to do, rescheduled when
-- the run waits (timer, retry backoff), and marked done when the run finishes.
-- One row per run means one lease per run: two workers can never advance the
-- same run at the same time while a lease is active.
ALTER TABLE jobs ADD COLUMN key text;
CREATE UNIQUE INDEX jobs_key_idx ON jobs (key) WHERE key IS NOT NULL;

CREATE TABLE workflow_runs (
    id            text PRIMARY KEY,
    workflow_type text        NOT NULL,
    task_queue    text        NOT NULL,
    input         jsonb       NOT NULL,
    status        text        NOT NULL DEFAULT 'running'
                  CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
    result        jsonb,
    error         text,       -- final error, or the latest task error while running
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz
);
CREATE INDEX workflow_runs_created_idx ON workflow_runs (created_at DESC);

-- The event history. Append-only: the only way state changes is by adding an
-- event with the next sequence number. (run_id, seq) as the primary key means
-- two writers racing to append "event #n" cannot both succeed.
CREATE TABLE workflow_events (
    run_id      text        NOT NULL REFERENCES workflow_runs (id),
    seq         int         NOT NULL CHECK (seq > 0),
    type        text        NOT NULL,
    command_id  int,        -- which ctx.Step/Sleep/... call (0, 1, 2, ...) this event belongs to
    name        text,       -- the step/timer name given in code
    payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    lease_token bigint,     -- fencing token of the task that wrote it (NULL: written by the API)
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq)
);

CREATE FUNCTION workflow_events_append_only() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'workflow_events is append-only (% rejected)', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER workflow_events_no_update_delete
    BEFORE UPDATE OR DELETE ON workflow_events
    FOR EACH ROW EXECUTE FUNCTION workflow_events_append_only();
