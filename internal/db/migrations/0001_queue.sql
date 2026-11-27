-- Step 0: a job queue with leases, retries and a dead-letter table.

-- Every claim draws a fresh token from this sequence. Tokens only ever grow,
-- so "my token is no longer the job's token" is a reliable lease-lost test.
CREATE SEQUENCE lease_token_seq;

CREATE TABLE jobs (
    id               bigserial PRIMARY KEY,
    queue            text        NOT NULL,
    payload          jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status           text        NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'running', 'done')),
    attempts         int         NOT NULL DEFAULT 0,
    max_attempts     int         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    run_at           timestamptz NOT NULL DEFAULT now(),
    lease_owner      text,
    lease_token      bigint,
    lease_expires_at timestamptz,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

-- Claim scans two disjoint sets: pending jobs that are due, and running jobs
-- whose lease has expired. One partial index for each keeps both scans small
-- no matter how many finished jobs pile up.
CREATE INDEX jobs_pending_idx ON jobs (queue, run_at, id) WHERE status = 'pending';
CREATE INDEX jobs_running_idx ON jobs (queue, lease_expires_at) WHERE status = 'running';

CREATE TABLE dead_jobs (
    id           bigint PRIMARY KEY,   -- same id the job had in jobs
    queue        text        NOT NULL,
    payload      jsonb       NOT NULL,
    attempts     int         NOT NULL,
    max_attempts int         NOT NULL,
    last_error   text,
    created_at   timestamptz NOT NULL,
    died_at      timestamptz NOT NULL DEFAULT now()
);
