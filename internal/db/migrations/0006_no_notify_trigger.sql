-- Step 6: remove the per-row NOTIFY trigger.
--
-- Under load it was the first bottleneck (see docs/steps/step-6.md): every
-- transaction that calls pg_notify takes a database-wide lock at commit and
-- holds it through its WAL flush, so all workflow starts were serialised,
-- one fsync each. Wake-ups are now sent by the server: in-process to its own
-- long polls, and at most one coalesced NOTIFY per queue per interval, outside
-- the hot transactions, for other server replicas (internal/server/notifier.go).
DROP TRIGGER jobs_notify ON jobs;
DROP FUNCTION jobs_notify();
