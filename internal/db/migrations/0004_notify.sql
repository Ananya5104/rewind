-- Step 3: wake long-polling workers as soon as a task becomes runnable.
--
-- Fires on every path that makes a job runnable now (new run, retry with no
-- delay, reschedule after a signal/wake, ...). Jobs scheduled for the future
-- (timers, backoff) are found by the server's periodic fallback poll.
-- The payload is the queue name; NOTIFY collapses duplicates within a transaction.
CREATE FUNCTION jobs_notify() RETURNS trigger AS $$
BEGIN
    IF NEW.status = 'pending' AND NEW.run_at <= now() THEN
        PERFORM pg_notify('rewind_tasks', NEW.queue);
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER jobs_notify
    AFTER INSERT OR UPDATE OF status, run_at ON jobs
    FOR EACH ROW EXECUTE FUNCTION jobs_notify();
