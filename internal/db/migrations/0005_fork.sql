-- Step 5: forking a run ("time travel").
--
-- A fork is a new run whose history starts as a copy of another run's history
-- up to (not including) command N, optionally followed by an edited result for
-- command N. Replay then reuses everything copied and runs live from N.

ALTER TABLE workflow_runs
    ADD COLUMN forked_from       text REFERENCES workflow_runs (id),
    ADD COLUMN forked_at_command int;

-- Provenance of each event. Copied events point at the event they were
-- copied from; an edited event is a result supplied by a person, not by code.
ALTER TABLE workflow_events
    ADD COLUMN source_run_id text,
    ADD COLUMN source_seq    int,
    ADD COLUMN edited        boolean NOT NULL DEFAULT false;
