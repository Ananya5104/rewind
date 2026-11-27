-- Step 2: signals, cancellation, wake-ups.

-- Set when a signal or cancel request arrives while the run's task is being
-- executed. When that task suspends, it is rescheduled for "now" instead of
-- its planned wake time, so the event is never missed.
ALTER TABLE jobs ADD COLUMN wake boolean NOT NULL DEFAULT false;

ALTER TABLE workflow_runs
    ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false,
    ADD COLUMN cancel_reason    text;

-- Signal inbox. Signals are delivered into history (SignalReceived) only by
-- the worker holding the run's lease, so the history keeps a single writer.
CREATE TABLE workflow_signals (
    id           bigserial PRIMARY KEY,
    run_id       text        NOT NULL REFERENCES workflow_runs (id),
    name         text        NOT NULL,
    payload      jsonb       NOT NULL DEFAULT 'null'::jsonb,
    created_at   timestamptz NOT NULL DEFAULT now(),
    consumed_seq int         -- history seq of the SignalReceived event, once delivered
);
CREATE INDEX workflow_signals_pending_idx ON workflow_signals (run_id, name, id) WHERE consumed_seq IS NULL;
