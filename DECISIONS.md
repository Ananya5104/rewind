# Design decisions and bug log

Every significant choice made while building Rewind, with the alternatives
considered and the trade-off accepted. Real bugs found along the way are logged
at the bottom of each step's section and in the [Bug log](#bug-log).

---

## Project-wide

### D-01 Name and layout
The project is called **Rewind**. Go module path `rewind` (local module; no
fake GitHub org). Layout: `internal/` for Go packages, `cmd/` for binaries,
`sdk/ts` for the TypeScript SDK, `ui/` for the React debugger, `docs/steps/`
for the learning notes.

### D-02 Tests run against a real Postgres, in a Linux container
- **Chosen:** every Go test creates its own throwaway database
  (`CREATE DATABASE t_<random>`) on a Postgres started by
  `docker-compose.test.yml`, and `scripts/test-go.sh` runs `go test` inside a
  `golang` Linux container.
- **Alternatives:** mocking the database (rejected: the guarantees live in SQL
  locking behaviour, a mock would test nothing); running `go test` on the
  Windows host (works for most tests, but the crash tests need SIGKILL and
  SIGSTOP, which Windows does not have).
- **Trade-off:** the signal-based tests carry a `//go:build unix` tag and do
  not compile on Windows. They are not skipped in the supported test command,
  which always runs on Linux. `go test ./...` on a Windows host therefore runs
  a subset; the README says so.
- If Postgres is unreachable, tests **fail** with instructions rather than
  skip. A skipped integration test looks like a passing one.

### D-03 Ports
Windows (Hyper-V/WSL) reserves large TCP ranges such as 50000-50059 and
54203-54976 on this machine; binding the test database to 54329 failed with
"access forbidden". Test Postgres uses **15432**, the dev stack's Postgres
**15433**, the engine's gRPC API **7233**, the HTTP API/UI **7280**.

---

## Step 0 — Job queue

### D-0.1 Claim with `SELECT ... FOR UPDATE SKIP LOCKED` inside a transaction
- **Chosen:** one transaction that (1) selects up to N claimable ids with
  `FOR UPDATE SKIP LOCKED`, then (2) updates them to `running` with a lease.
- **Alternatives:** `UPDATE ... WHERE id = (SELECT ... LIMIT 1)` without SKIP
  LOCKED (concurrent claimers serialize on the same row and one of them gets
  zero rows after waiting); advisory locks (work, but easy to leak and invisible
  in the table); `LISTEN/NOTIFY`-only (not durable).
- **Trade-off:** SKIP LOCKED gives up strict FIFO under contention: a row
  locked by a slow claimer is skipped and a later row handed out. A job queue
  does not need strict order; throughput and no-waiting matter more.

### D-0.2 A lease = owner + fencing token + expiry, all set by the database clock
- Every claim takes `nextval('lease_token_seq')`, so tokens strictly increase
  across all claims of all jobs. `Complete` and `Fail` only succeed with
  `WHERE id = $1 AND lease_token = $2 AND status = 'running'`.
- **Why a token and not just the owner name:** a worker that loses its lease and
  re-claims the same job later would have the same name; the token
  distinguishes the two claims.
- **Why database time (`now()`) everywhere:** worker clocks may disagree. All
  lease comparisons happen in SQL against one clock.
- **Trade-off:** leases are time-based, so a worker that pauses longer than its
  lease (GC pause, SIGSTOP, VM migration) will find its work rejected. That is
  the point: correctness over wasted work. Step 2 adds heartbeats so legitimate
  long jobs can keep their lease.

### D-0.3 An expired claim counts as an attempt
A crashed worker never calls `Fail`, so attempts are incremented at claim time.
When a job whose final attempt's lease expired is found by `Claim`, it is moved
to `dead_jobs` instead of being handed out again. Without this, a job that
crashes its worker every time (a "poison pill") would loop forever.

### D-0.4 Backoff: exponential, capped, with "equal jitter"
`delay = min(max, base·2^(n-1))`, then drawn uniformly from `[delay/2, delay]`.
- **Alternatives:** full jitter `[0, delay]` (better spread, but can retry
  almost immediately, which surprises people reading logs); no jitter
  (thundering herd when a dependency recovers).
- Jitter can be turned off, which the tests use to assert exact delays.

### D-0.5 Dead letters live in a separate table
Moved with `DELETE ... RETURNING` + `INSERT` in one statement, in the same
transaction as the decision. Keeps the hot `jobs` table small and makes
"what failed permanently" a trivial query. No automatic re-drive (out of scope).

### D-0.6 Finished jobs stay in `jobs` with `status = 'done'`
Partial indexes on `status = 'pending'` and `status = 'running'` keep claim
fast regardless of how many done rows accumulate. Deleting on completion was
the alternative; keeping them helps debugging. Archiving is Step 6.

---

## Step 1 — Durable workflows

### D-1.1 Replay-based execution, steps run inline in the workflow task
- **Chosen:** workflow code is a plain function. Each `Step`/`Sleep` call is a
  *command* with a position. On every task the function runs from the top;
  commands whose result is in history return it without executing; the first
  command without a result executes live and its result is appended.
- **Alternatives:** (a) Temporal-style split into workflow tasks and activity
  tasks (each step queued separately, possibly to another worker): more
  flexible routing, twice the moving parts. (b) Checkpointing serialized
  program state: no determinism requirement, but Go cannot serialize a stack.
- **Trade-off:** workflow code must be deterministic (same input + same
  recorded results => same sequence of commands). Step 2 detects violations.
  Steps run on the worker holding the run's lease, so a slow step occupies a slot.

### D-1.2 One task row per run, reusing the Step 0 queue
- **Chosen:** `jobs.key = 'run:<id>'` (unique). The row is claimed when the run
  has work, *rescheduled* (`pending`, `run_at` = wake time, `attempts = 0`)
  when the run waits, and marked done when it finishes.
- **Why:** one row per run means one lease per run, so two workers can never
  advance a run concurrently while a lease is active. Timers and retry backoff
  reuse the queue's `run_at` instead of a separate timer service.
- **Alternative:** a new job per wake-up (needs dedup plus a per-run lock).

### D-1.3 History is append-only, enforced by the database
`(run_id, seq)` primary key plus a trigger rejecting `UPDATE`/`DELETE` on
`workflow_events`. Writers use `seq = len(history) + 1`; a writer with a stale
view hits a unique violation (`ErrHistoryConflict`) and abandons its task.
Each event stores the `lease_token` of the task that wrote it, for auditing
(Step 4's checker uses it).

### D-1.4 Each step result is committed immediately, in its own transaction
Batching a task's events into one commit is faster, but a crash then loses
every step run in that task, so they all re-run. Per-step commits make the
at-least-once window exactly one step wide.

### D-1.5 Retries are durable
A failed attempt appends `StepFailed{attempt, error, next_retry_at}` and the run
suspends until `next_retry_at` (the task row is parked in the queue).
- **Alternative:** retry in a loop with `time.Sleep` in the worker: holds a
  lease and slot during backoff; a crash forgets how many attempts were made.
- A step that fails for good appends `StepFailed{final: true}` and `Step`
  returns `*StepError`; replay returns the same error from history, so error
  handling in workflow code is deterministic too. `NonRetryable(err)` skips retries.

### D-1.6 What fails a workflow vs. what retries the task
- Error returned by workflow code (incl. `*StepError`) => `WorkflowFailed`, a
  business outcome recorded in history.
- Panic in workflow code, persistence error, lost lease => the *task* fails and
  is retried with backoff; history untouched. These are bugs or infrastructure
  trouble; failing the run permanently would turn a transient problem (or a bug
  fixed by the next deploy) into lost work.
- Panic inside a step => a failed step attempt, retried per its policy.

### D-1.7 Durable timers store an absolute fire time
`Sleep` appends `TimerStarted{fire_at}` once; replays read it back, so restarts
don't reset the timer. The task is rescheduled to `fire_at`, so no worker waits.
`TimerFired` is appended when passed (for the timeline, not for correctness).

### D-1.8 Deadlines use an estimate of the database clock
At task start the worker reads `now()` once and advances it with its local
monotonic clock. All deadlines are in database time, so skewed worker clocks
agree. Truncated to microseconds (bug B-1).

### D-1.9 Suspension is an error value plus a flag
`Step`/`Sleep` return `ErrSuspended`, which code passes up like any error. The
`Context` also records the suspension, so if user code swallows the error the
engine still parks the run instead of completing it wrongly.
- **Alternative:** `panic` to unwind: no plumbing, but un-Go-like and broken
  by any `recover` in user code.

### D-1.10 The at-least-once gap is documented and tested, not hidden
A crash after a step's side effect but before `StepCompleted` commits re-runs
the step. No engine can close that gap for arbitrary external systems. The
answer is `StepInfo.IdempotencyKey()` (`run/command/name`, stable across attempts
and re-executions), passed to the downstream system so it drops duplicates.
`TestCrashAfterSideEffectBeforeSaveReRunsStep` shows each step executing twice
while its keyed side effect happens once.

---

## Bug log

Real bugs found while building, in the order they were found.

| # | Step | Symptom | Root cause | Fix |
|---|------|---------|------------|-----|
| B-1 | 1 | `TestDurableTimerSurvivesWorkerRestart`: task `run_at` was 0.4µs earlier than `fire_at` in history | Go times carry nanoseconds. `fire_at` went into JSON with nanoseconds; `jobs.run_at` (timestamptz) keeps microseconds. The task could wake fractionally before `fire_at`, see the timer not due, and park again: one wasted wake-up per timer | Truncate the engine clock to microseconds (`newClock`, `internal/engine/engine.go`) |
| B-2 | 1 | (tooling) DECISIONS.md truncated to 0 bytes while editing | A Python edit script on Windows used the cp1252 default encoding and failed on a non-ASCII character after opening the file for writing | Restored from git; all scripted edits now run with `PYTHONUTF8=1`. Not a product bug, logged for honesty |
