# Step 0 — A job queue on Postgres

**Goal:** enqueue jobs, let many workers claim them safely with a lease,
retry failures with backoff, and park permanently failing jobs in a
dead-letter table.

**Done when:** several workers run at once, no job is claimed twice while its
lease is active, and a job held by a worker killed with `kill -9` is picked up
after its lease expires. ✅ (see "How the tests prove it")

---

## 1. Concepts

**Job queue.** A table of work items. Producers insert rows; workers take
rows, do the work, and mark them done. Using Postgres as the queue means the
job and your business data can be written in the same transaction, and there
is one fewer system to run.

**Claiming.** The hard part is letting many workers take jobs at the same time
without two of them taking the same job, and without them waiting on each
other. Postgres row locks plus `SKIP LOCKED` solve this:

```sql
SELECT id FROM jobs WHERE <claimable> ORDER BY run_at LIMIT 10
FOR UPDATE SKIP LOCKED;
```

`FOR UPDATE` locks the selected rows until the transaction ends.
`SKIP LOCKED` tells other transactions running the same query to pass over
rows that are already locked instead of blocking on them. So ten workers
running this query at once each get a different set of rows, immediately.

**Lease.** A claim is not permanent. The worker gets the job *until a
deadline* (`lease_expires_at`). If it crashes, nobody has to notice or clean
up: once the deadline passes, the job is claimable again. This is how a queue
survives `kill -9`, power loss, or a network partition, where the worker cannot
tell anyone it is gone.

**Fencing token.** Leases create a new danger: a worker that was merely *slow*
(not dead) may come back after its lease expired and someone else took the job.
If it then marks the job done, it overwrites the new owner's work. So each
claim gets a unique, increasing number (`lease_token`). Finishing a job is
allowed only with the current token:

```sql
UPDATE jobs SET status = 'done' WHERE id = $1 AND lease_token = $2 AND status = 'running';
-- 0 rows affected  =>  ErrLeaseLost
```

**At-least-once delivery.** A job can run more than once: if a worker does the
work and dies before marking it done, the job is retried. Queues built on
leases are at-least-once. Handlers must be idempotent (more on this in Step 1).

**Backoff and jitter.** A failing job is retried later, with the wait doubling
each time (`base·2^(n-1)`, capped). Jitter randomizes the wait slightly so that
a thousand jobs that failed together don't all retry in the same millisecond.

**Dead-letter queue.** After `max_attempts`, the job is moved to `dead_jobs`
for a human to look at, rather than retried forever.

## 2. Design

```
          Enqueue                    Claim (FOR UPDATE SKIP LOCKED)
producer ────────► jobs ◄────────────────────────────────── worker
                  status: pending ──► running ──► done
                            ▲            │ Fail (attempts left): back to pending, run_at = now()+backoff
                            └────────────┘
                                         │ Fail (no attempts left) or lease expired on last attempt
                                         ▼
                                     dead_jobs
```

A job is **claimable** when either
- `status = 'pending' AND run_at <= now()` (new, or a retry whose backoff passed), or
- `status = 'running' AND lease_expires_at <= now()` (its worker died or hung).

All times come from the database clock (`now()`), never from workers.

## 3. Files to read, in order

1. `internal/db/migrations/0001_queue.sql` — the `jobs` and `dead_jobs` tables,
   the token sequence, and the two partial indexes.
2. `internal/queue/queue.go`
   - `Claim` — the transaction: select-with-SKIP-LOCKED, dead-letter exhausted
     expired jobs, update the rest to `running` with a new token.
   - `Complete` and `Fail` — both fenced by `lease_token`.
   - `Backoff.Delay` — the retry delay formula.
   - `moveToDeadLetter` — one `DELETE ... RETURNING` feeding an `INSERT`.
3. `internal/queue/worker.go` — a small polling loop with a concurrency limit.
   Note it records the job's outcome with a fresh context, so a shutdown does
   not lose the result of work that already happened.
4. `internal/queue/queue_test.go`, then `internal/queue/process_unix_test.go`.
5. `internal/testprocs/queueworker/main.go` — the worker the crash tests kill.

## 4. Failure cases handled

| Failure | What happens |
|---|---|
| Two workers claim at the same instant | SKIP LOCKED: each gets different rows |
| Worker killed with `kill -9` while holding a job | Lease expires; next `Claim` re-takes it, attempt count +1, new token |
| Worker slower than its lease | Another worker reclaims; the slow worker's `Complete`/`Fail` returns `ErrLeaseLost` and changes nothing |
| Handler returns an error | `Fail`: back to pending with exponential backoff |
| Job fails on its last attempt | Moved to `dead_jobs` with the last error |
| Job's worker crashes on every attempt (poison pill) | After `max_attempts` expired leases, `Claim` dead-letters it instead of handing it out |
| Shutdown while handlers run | Context cancelled; worker waits for in-flight handlers and records their outcome |

## 5. How the tests prove the guarantees

Run: `./scripts/test-go.sh ./internal/queue/... -count=1 -v`

- `TestConcurrentClaimersNeverShareAJob` — 16 goroutines with their own
  connections race to claim 2000 jobs with a 1-hour lease. Every job must be
  claimed exactly once.
- `TestWorkerProcessesNeverOverlapLeases` — **done-when check.** Six separate
  worker *processes* drain 1500 jobs with a 300 ms lease. Every 50th job sleeps
  600 ms on its first attempt, so its lease really expires and another worker
  really reclaims it. Each claim is logged to an audit table with its database
  timestamps. The test then asks Postgres: is there any job where a claim
  started before the previous claim's lease expired?
  (`lag(lease_expires_at) OVER (PARTITION BY job_id ORDER BY token)`). It must
  find none; it also checks every job finished, none were dead-lettered, all six
  workers took part, and that re-claims actually happened (otherwise the test
  would be vacuous).
- `TestKilledWorkerJobIsReclaimedAfterLeaseExpiry` — **done-when check.** A
  worker process claims a job with a 2 s lease and is killed with `SIGKILL`.
  The test keeps trying to claim the job until just before the lease deadline
  (must get nothing), then waits until it can claim it, and checks: same job,
  attempt 2, larger token, claimed at or after the old deadline.
- `TestStaleLeaseCannotComplete` — the fencing rule for `Complete` and `Fail`.
- `TestRetryWithBackoffThenDeadLetter` — exact 200 ms then 400 ms delays
  (jitter off), not claimable early, dead-lettered after attempt 3 with the
  last error.
- `TestExpiredLeaseOnFinalAttemptIsDeadLettered` — the poison-pill rule.
- `TestBackoffDelay` — formula, cap, overflow, jitter bounds.

The crash and concurrency tests were run 5 times in a row (`-count=5`) with no
failures before this step was committed.

## 6. Interview questions

**Q: Why `SKIP LOCKED` instead of just `FOR UPDATE`?**
With plain `FOR UPDATE`, every worker's query wants the same "first N" rows;
all but one block until the first commits, then re-check and often find the
rows taken. Throughput collapses to one claimer at a time. `SKIP LOCKED` lets
each claimer take the next unlocked rows immediately.

**Q: Can a job be processed twice?**
Yes. If a worker finishes the work but dies before `Complete` commits, the
lease expires and the job runs again. This is at-least-once delivery. You
cannot get exactly-once *execution* with external side effects; you get
effectively-once by making handlers idempotent (e.g. an idempotency key the
downstream system deduplicates on).

**Q: What stops a slow worker from overwriting the result of the worker that
took over its job?**
The fencing token. `Complete` requires `lease_token = <mine>`. The new claim
changed the token, so the stale update matches zero rows.

**Q: Why use the database clock?**
Lease expiry compares a timestamp written by one machine against "now" on
another. If both are the database's `now()`, clock skew between workers can't
cause two simultaneous owners.

**Q: What's the failure mode of leases?**
A worker that is paused (GC, `SIGSTOP`, VM freeze) longer than its lease
loses the job while it still thinks it owns it. The token protects the
database, but the paused worker may already have caused external side effects.
Mitigations: heartbeats to extend leases (Step 2), idempotent side effects, and
passing the fencing token to downstream systems so they can reject stale writers.

**Q: Why not Redis/Kafka/RabbitMQ?**
Postgres is already there, is durable, and lets you enqueue in the same
transaction as the business write (no dual-write problem). The cost is lower
peak throughput than a purpose-built broker; for the job rates most services
have, Postgres is enough (see Step 6 for measured limits).

**Q: How do you avoid the queue table becoming slow as it fills with done jobs?**
Partial indexes over only `pending` and `running` rows, so claim cost depends
on the live backlog, not history. Plus archiving/cleanup (Step 6).
