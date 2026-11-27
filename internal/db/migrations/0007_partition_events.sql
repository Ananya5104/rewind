-- Step 6: partition the event history by hash of run_id.
--
-- Every query on workflow_events is per run (load one history, append one
-- event), so hash partitioning by run_id prunes to exactly one partition, and
-- each partition's primary-key index, heap and autovacuum work stay 1/8 of the
-- total. It does NOT make a single Postgres node faster at raw inserts; the
-- measured effect is in docs/steps/step-6.md.
--
-- Range partitioning by time was the alternative (cheap DROP of old
-- partitions), but a run's events can span any time range, and archiving
-- here moves whole runs (0008), so hash fits the access pattern better.

ALTER TABLE workflow_events RENAME TO workflow_events_unpartitioned;
DROP TRIGGER workflow_events_no_update_delete ON workflow_events_unpartitioned;

CREATE TABLE workflow_events (
    LIKE workflow_events_unpartitioned INCLUDING DEFAULTS INCLUDING CONSTRAINTS
) PARTITION BY HASH (run_id);

ALTER TABLE workflow_events ADD PRIMARY KEY (run_id, seq);
ALTER TABLE workflow_events ADD FOREIGN KEY (run_id) REFERENCES workflow_runs (id);

DO $$
BEGIN
    FOR i IN 0..7 LOOP
        EXECUTE format('CREATE TABLE workflow_events_p%s PARTITION OF workflow_events
                        FOR VALUES WITH (MODULUS 8, REMAINDER %s)', i, i);
    END LOOP;
END $$;

INSERT INTO workflow_events SELECT * FROM workflow_events_unpartitioned;
DROP TABLE workflow_events_unpartitioned;

-- Append-only, as before, except inside an archiving transaction (0008),
-- which sets rewind.archiving = 'on' to move whole finished runs out.
CREATE OR REPLACE FUNCTION workflow_events_append_only() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'DELETE' AND current_setting('rewind.archiving', true) = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'workflow_events is append-only (% rejected)', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER workflow_events_no_update_delete
    BEFORE UPDATE OR DELETE ON workflow_events
    FOR EACH ROW EXECUTE FUNCTION workflow_events_append_only();
