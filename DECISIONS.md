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

## Bug log

Real bugs found while building, in the order they were found.

| # | Step | Symptom | Root cause | Fix |
|---|------|---------|------------|-----|
