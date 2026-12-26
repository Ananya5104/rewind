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

## Step 2 — Correctness under failure

### D-2.1 Fencing: every history write locks the task row and checks the token
- **Chosen:** in the same transaction as each append,
  `SELECT 1 FROM jobs WHERE id=$job AND lease_token=$token AND status='running' FOR NO KEY UPDATE`.
  No row => `ErrLeaseLost`, rollback. While the row is locked, `Claim`
  (SKIP LOCKED) passes over it, so a lease cannot change hands between the
  check and the commit.
- **Why the primary key isn't enough:** `(run_id, seq)` only catches a stale
  writer if the new owner has *already* written that seq. A frozen worker that
  wakes up before the new owner writes would win the race and the new owner
  would be the one rejected. `TestFrozenWorkerStaleWriteIsRejected` builds
  exactly that situation and asserts history has 3 events when A is rejected.
- **Alternative:** compare-and-set on a per-run version column. Equivalent
  safety, but the lease token already exists and already means "who owns this".
- `FOR NO KEY UPDATE` rather than `FOR UPDATE`: it doesn't block inserts into
  tables with foreign keys to `jobs` (none today) and is the lighter lock that
  still conflicts with the claimer's `UPDATE`.

### D-2.2 Writes are decided by the database, not by the worker's belief
Appends run on a context detached from the task's cancellation
(`context.WithoutCancel` + timeout). A worker that *thinks* it lost its lease
(heartbeat failed) still lets the database decide; a worker that *thinks* it
owns the lease can still be rejected. One authority, no split-brain logic.

### D-2.3 Heartbeats extend the lease every Lease/3 and cancel the step on loss
- Three heartbeats per lease tolerates one or two slow/failed heartbeats.
- If the heartbeat finds the lease gone, it cancels the task context with
  cause `ErrLeaseLost`, so long steps that honour `ctx` stop doing useless work.
  It cannot stop a step that ignores `ctx` — fencing still stops its write.
- The heartbeat also reads `cancel_requested`, so cancellation reaches a
  running step within Lease/3 without a separate channel.

### D-2.4 Nondeterminism detection by (kind, name) per command position
- At each command, the first recorded event for that position must have the
  same kind (step / sleep / signal wait) and name. When the workflow returns,
  history must not contain more commands than the code made.
- **On mismatch:** no write happens (the error is sticky on the Context, so
  even code that swallows it can't append later), the *task* fails with a
  message naming the position, what history has and what the code asked for,
  and the run stays `running` with that message in `workflow_runs.error`. The
  task retries with backoff, so rolling back the deploy resumes the run.
- **Alternatives:** fail the run permanently (loses work over a deploy
  mistake); hash the workflow source (catches harmless changes too, e.g.
  comments); explicit versioning API (`GetVersion` in Temporal) — the proper
  way to *evolve* in-flight workflows, out of scope here and listed in Known limits.
- **What it can't detect:** changes that keep names and kinds but change
  behaviour (e.g. different inputs to the same step). Step inputs are not
  recorded, so they can't be compared.

### D-2.5 Signals: an inbox table, delivered into history by the lease holder
- `Signal` inserts into `workflow_signals` and wakes the run. The worker
  delivers a signal into history (`SignalReceived`) when code calls
  `WaitSignal(name)`, in one fenced transaction that also marks it consumed.
- **Why not let the sender append to history directly:** history would have
  two writers (API and worker) racing on `seq`; every race would cost a task.
  With an inbox, history keeps a single writer (whoever holds the lease), and
  the *order* in which signals are consumed is recorded, so replay is
  deterministic.
- Oldest-first per name; each signal delivered exactly once (consumed mark and
  history append commit together).

### D-2.6 The wake flag closes the "signal during a running task" race
If a signal arrives after the task checked the inbox but before it parked
itself, parking for "never" would lose the wake-up. `WakeKeyed` sets
`jobs.wake = true` on a running task; `RescheduleWith` then uses `now()`
instead of the planned time. Claim clears the flag (the new task reads the
inbox anyway). All three statements touch the same row, so row locking orders them.

### D-2.7 Cancellation is cooperative and recorded
`Cancel` sets `cancel_requested` and wakes the run. It takes effect at the next
command boundary, at the next heartbeat for a running step (step context
cancelled), or at the start of the next task. The run ends with
`WorkflowCancelled{reason}` and status `cancelled`. An attempt interrupted by
cancellation is not recorded as a step failure. No compensation/cleanup hooks
(out of scope).

---

## Step 3 — Engine server and TypeScript SDK

### D-3.1 The server owns the database; workers run replay in their SDK
- **Chosen:** workers never touch Postgres. They long-poll `PollTask`, get the
  run's full history, replay it locally, and send each new event with
  `RecordEvent(token, event)`. The server applies the same fenced writes as
  the Go engine (`engine.Store`).
- **Alternatives:** (a) workers connect to Postgres directly (simpler, but
  every worker needs DB credentials and connections, and every SDK has to
  reimplement the SQL); (b) server-side execution (can't run user TypeScript
  in a Go server).
- **Trade-off:** one RPC per recorded event. Fine for workflows whose steps do
  real work (an LLM call is seconds; an RPC is ~1 ms).

### D-3.2 Full history is shipped on every task
No sticky caches or incremental history. Each task replays from the start.
O(n) per task for an n-event history; long-running loops should be split
(Known limits). Keeps the protocol stateless and restart-safe.

### D-3.3 gRPC with JSON payloads inside protobuf strings
Typed envelopes (runs, events, tokens) in protobuf; user data and event
payloads as JSON strings. User inputs/outputs are arbitrary JSON anyway, and
the payload shapes are shared with the Go engine's history format, so the CLI
and UI read runs from either SDK identically.

### D-3.4 TypeScript loads the .proto at runtime (no TS codegen)
`@grpc/proto-loader` reads `proto/rewind/v1/rewind.proto`. Wire types are a
small hand-written `types.ts`. Avoids a protoc toolchain for the TS side.
Trade-off: the TS types can drift from the proto; the e2e tests catch drift.
Go code is generated in a container (`scripts/gen-proto.sh`) and committed.

### D-3.5 Node 24 runs TypeScript directly (type stripping), no build step
`tsc --noEmit` is used only for type checking. Constraint: "erasable" syntax
only (no enums, no parameter properties) — the compiler option
`erasableSyntaxOnly` enforces it.

### D-3.6 Long-poll wake-ups: NOTIFY from a trigger, plus a fallback poll
A trigger on `jobs` sends `pg_notify('rewind_tasks', queue)` whenever a job
becomes runnable now. One listener connection per server fans out to waiting
`PollTask` calls. Future-dated tasks (timers, backoff) are picked up by a
500 ms fallback re-check. Notifications only reduce latency; losing one costs
at most the fallback interval. On listener reconnect, all pollers are woken.
- **Alternative:** poll only (simple, but either slow or wasteful).

### D-3.7 Making restarts invisible to workers
- SDK retries `UNAVAILABLE`/`INTERNAL`/`DEADLINE_EXCEEDED` with capped backoff
  for up to one lease length; after that, fencing would reject the write anyway.
- `RecordEvent` is **idempotent for the same task**: if the event at that seq
  already exists with the caller's lease token, the earlier attempt committed
  and its response was lost; report success instead of a conflict.
- If the poller's client goes away right after a claim, the server gives the
  task back immediately instead of waiting for the lease to expire.

### D-3.8 What fails a TypeScript run vs. retries the task
Mirrors Go: `StepError` (retries exhausted) and `WorkflowError` (deliberate)
fail the run; any other exception from workflow code is treated as a bug and
the task is retried with history untouched (same idea as Temporal's TS SDK,
where only application failures fail a workflow).

### D-3.9 Suspension in JS: a promise that never settles
When the workflow must stop for this task (suspend, nondeterminism, cancel,
lease lost), the SDK call returns a promise that never resolves, and the
executor races the workflow against a "halted" promise. User `try/catch`
can't swallow it (unlike throwing a special error). Step results are
round-tripped through JSON so live and replayed values are identical.

### D-3.10 Cancellation of a TS step that ignores its AbortSignal
The TS worker halts as `cancelled` as soon as the heartbeat sees the request;
the abandoned step promise keeps running in the background (JS can't kill it)
and its result is discarded. The Go engine instead waits for such a step to
return. Documented difference.

### D-3.11 CLI in Go, shipped inside the server image
`rewind start|list|show|signal|cancel|health`. `docker compose exec server rewind ...`
needs nothing installed on the host. `rewind health` doubles as the
container healthcheck (no curl in the image).

---

## Step 4 — Chaos testing and benchmarks

### D-4.1 Checking "no finished step re-run" from recorded data, with lease tokens
- **Problem:** a step may legitimately run twice (crash after the side effect,
  before the save). A naive "each step ran once" check would fail correct
  runs; a timestamp comparison between "completion committed" and "execution
  started" depends on clocks in different containers.
- **Chosen:** each step execution reports `(run, step, lease_token)` to a ledger
  before returning; each `StepCompleted` stores the token of its writer. If
  `StepCompleted` was committed under token T, then (by fencing) any task with
  token > T was claimed after that commit and saw the completion in history,
  so an execution under a token > T is a real violation. Executions under
  tokens < T are the at-least-once window (reported, allowed). Exactly one
  execution under T itself. No clocks involved.
- The checker has its own tests that build violating histories/ledgers by hand
  and assert each violation is detected.

### D-4.2 The ledger lives in the harness process, not in the system under test
Workers POST to an HTTP endpoint in the harness (via `host.docker.internal`).
The harness is never killed, so the ledger survives every fault. Kept in memory
and appended to `ledger.jsonl` for post-mortems.

### D-4.3 Fault menu and weights
45% SIGKILL a worker (restart after 0–3 s), 15% freeze a worker for 1.5x its
lease with `docker pause` (cgroup freezer; equivalent to SIGSTOP for the whole
container, creating a zombie), 25% SIGKILL the server, 15% SIGKILL Postgres
(crash recovery from WAL with fsync on). A fault every 2–8 s. Overlapping
faults on *different* containers are allowed; the same container is never
faulted twice at once. The seed is printed and recorded so a fault schedule can
be replayed (the timing of the system's reactions still varies).

### D-4.4 The harness tolerates ambiguity like a real client would
Starts use client-chosen run ids and are retried until success or
`ALREADY_EXISTS` (an ambiguous failure followed by "already exists" means the
first try worked). Signals are retried; a duplicate send leaves an extra
unconsumed signal in the inbox, and the checker requires exactly one
`SignalReceived` per run (signal sends are at-least-once at the API level).

### D-4.5 Benchmarks: open-loop arrivals, latency from the intended start
- **Coordinated omission:** a closed-loop client (send, wait, send) slows down
  when the server slows down, so it stops sampling exactly when latency is bad.
  `loadgen` schedules start *i* at `t0 + i/rate` and fires it at that time no
  matter what; latency = `completed_at − intended start`, so time spent queued
  behind a slow server is counted.
- **Clocks:** completion times come from Postgres (`clock_timestamp()` in the
  completing transaction). `loadgen` runs in a container on the same Docker
  host, so both read the same kernel clock.
- **Sustained** means: all measured runs finished within the drain window, no
  start errors, and completion throughput ≥ 95% of the target rate.
- Percentiles are exact nearest-rank over every measured run (no sampling,
  no histogram approximation).
- The numbers describe this machine (Docker Desktop on Windows, WSL2). The
  results file records CPU, core count, memory, kernel, worker count and commit.

### D-4.6 `completed_at` uses `clock_timestamp()`
`now()` in Postgres is the *transaction start* time. For latency measurement,
the completion timestamp should be as late as possible in the completing
transaction, so `completed_at = clock_timestamp()`.

---

## Step 5 — Time-travel debugger

### D-5.1 Time travel = fork a new run from a prefix of history
- **Chosen:** "rewind to step N, edit, replay" creates a *new* run. Its history
  is a copy of the source's events for commands `0..N-1`, plus (optionally) an
  edited `StepCompleted` for command N. Then it is scheduled like any run.
  Deterministic replay does the rest: copied results (including LLM calls)
  are returned from history, the edited step returns the edited value, and
  everything after N runs live.
- **Alternatives:** (a) rewrite the original run's history (violates
  append-only, destroys the evidence you are debugging); (b) a separate
  "replay mode" in the SDK that intercepts calls (two execution paths to
  keep consistent). Forking reuses the exact production path.
- **Provenance is stored, not inferred:** each copied event keeps
  `source_run_id`/`source_seq`; edited events have `edited = true`; the run
  has `forked_from`/`forked_at_command`. "How many LLM calls were reused" is
  then a query over recorded data.
- Only *step* results can be edited (not timers or signals). Editing a signal
  would be a reasonable extension but wasn't needed.

### D-5.2 "Reusing saved LLM calls" means the history prefix
The fork reuses every LLM call before the fork point because they are in its
history. LLM calls after the fork point run live, even if their request
happens to equal one in the source run. A content-addressed cache across runs
would save more, but it changes semantics (identical request ⇒ assumed
identical answer) and was not required.

### D-5.3 The agent is a hand-written loop of durable steps
Each LLM call (`llm-<turn>`) and each tool call (`tool-<turn>.<i>-<name>`) is a
step. The SDK's tool runner can't be used because the runner owns the loop,
and each turn must be its own durable step. The LLM step stores the whole
assistant `content` (thinking blocks included — they must be sent back
unchanged), `stop_reason`, model and usage. Step names are deterministic, so
replay matches them.

### D-5.4 Claude by default when a key is present, deterministic mock otherwise
`LLM_PROVIDER=claude|mock`; default `claude` if `ANTHROPIC_API_KEY` is set,
else `mock`. The compose stack, every test and the demo force `mock` (no key,
no cost). The Claude backend uses `claude-opus-5-5`, the key from the
environment via the SDK, and server-side refusal fallback
(`fallbacks: "default"`). The mock is a small deterministic policy over the
conversation (which tool results exist yet), so a fork that changes a tool
result really changes what the "LLM" says next.

### D-5.5 The demo bug is a real code bug in a tool, fixed by editing data
`convert_currency` divides by the rate when `FX_BUG` is on (default). The
debugger story: the final answer is wrong → the timeline shows the LLM asked
correctly and the tool returned the wrong number → edit that step's output →
replay confirms that with a correct tool the agent answers correctly, without
paying for the earlier LLM calls again. (Then you'd fix the code, `FX_BUG=0`.)

### D-5.6 Browser UI talks JSON over HTTP; served by the server
Browsers can't speak gRPC without a proxy, so the server exposes a small
JSON API on its HTTP port (list, get with history, start, fork) — the same
engine calls as gRPC. The built UI is baked into the server image and served
from `UI_DIR`. Hash routing, polling every 1 s while a run is running, no
state library. View-model logic (grouping events into commands, aligning two
runs, counting reuse) is pure and unit-tested (`ui/src/model.test.ts`).

### D-5.7 Test JS dependencies live in a container volume
npm workspace links created on Windows are junctions that Linux can't follow,
so the e2e test container gets its own `node_modules` volume, reinstalled when
`package-lock.json` changes. Host installs are untouched.

---

## Step 6 — Scale

Method: measure first (`scripts/diagnose.sh` samples Postgres wait events and
per-container CPU under load), change one thing, measure again with the same
script on an otherwise idle machine. Numbers are in docs/steps/step-6.md.

### D-6.1 First bottleneck: NOTIFY from inside every start transaction
- **Found:** at 300 starts/s, 20–26 of the server's 32 database connections
  were waiting in `COMMIT` on `Lock: object`. Postgres takes a database-wide
  lock when committing any transaction that called `pg_notify` and holds it
  through the WAL flush, so every workflow start (Step 3's trigger) committed
  one at a time, one fsync each — no group commit. Starts then held pool
  connections, starving the worker RPCs that finish runs, and throughput fell
  below what the system handled at lower load (collapse, not a plateau).
- **Changed:** dropped the trigger. The server wakes its own long polls
  in-process (exactly one poll per new task — no thundering herd), and sends
  at most one coalesced `NOTIFY` per queue per 50 ms, outside the hot
  transactions, for other server replicas.
- **Alternatives:** keep the trigger but notify only when no one is polling
  (still per-transaction); polling only (latency or load); an external broker
  (another moving part).
- **Trade-off:** a task made runnable by something other than this server's
  API (e.g. a timer coming due, or a run woken on another replica between
  flushes) is found by the fallback re-check or the coalesced NOTIFY, up to
  ~500 ms / ~50 ms later.

### D-6.1b Second bottleneck: the claim query read the whole backlog
- **Found** (after D-6.1, at 600/s offered): Postgres at 5–7 cores, the claim
  query the hottest statement. `EXPLAIN ANALYZE` with a 20 000-task backlog:
  the single query `(pending AND due) OR (running AND lease expired) ORDER BY
  run_at LIMIT 1 FOR UPDATE SKIP LOCKED` became a BitmapOr over both partial
  indexes, read all 20 000 rows, and sorted them to return one: 6.4 ms of CPU
  per claim, growing linearly with the backlog. The further behind the system
  fell, the more each claim cost: a positive feedback loop.
- **Changed:** two queries in the claim transaction — expired leases first
  (`ORDER BY lease_expires_at LIMIT n`), then due pending tasks
  (`ORDER BY run_at, id LIMIT n`, matching `jobs_pending_idx`). Each is an
  ordered index scan that stops after n unlocked rows: 0.055 ms at the same
  backlog (5 buffers instead of 369).
- **Trade-off:** expired-lease tasks are now preferred over pending ones
  rather than strictly ordered by `run_at` (they are older anyway). Queue
  tests (incl. the multi-process lease-overlap audit) re-run 3x.

### D-6.2 Backpressure: admission control on starts, not on workers
- Reject a start (`RESOURCE_EXHAUSTED`, HTTP 429) when the queue's runnable
  backlog ≥ `REWIND_MAX_BACKLOG` (default 1000), or when
  `REWIND_MAX_CONCURRENT_STARTS` (default 8) start transactions are already
  in flight and no slot frees within 100 ms.
- **Why at the front door:** work that is already admitted must finish;
  shedding it mid-run wastes everything done so far. Bounding the backlog
  bounds the queueing delay of what is accepted, and capping concurrent start
  transactions keeps database connections for the workers that drain the system.
- The backlog is a snapshot refreshed every 250 ms (one indexed `count(*)` per
  queue), so the limit can be overshot by a quarter second of arrivals. Cheap
  and good enough; an exact count per start would cost a query per start.
- Per queue: a flooded queue does not block starts on other queues.
- **Alternative:** unbounded queueing (what Step 4 measured: collapse), or a
  token bucket on arrival rate (needs a configured capacity, which differs per
  machine; backlog adapts automatically).

### D-6.3 Event storage partitioned by hash(run_id), 8 partitions
Every history query is per run, so partition pruning always hits exactly one
partition; per-partition indexes, heaps and vacuum work are smaller. Range by
time was rejected because archiving moves whole runs (any age range) rather
than dropping time slices. Partitioning does not make one Postgres node
faster at raw inserts; its measured effect is reported in step-6.md as is.

**Measured cost (kept anyway, documented):** three 60 s runs at 400/s each:
p99 399–483 ms unpartitioned vs 642–668 ms partitioned, same throughput.
On one node, partitioning makes latency near capacity worse. It is kept
because partitioned event storage was a stated requirement and it bounds
per-partition index size and vacuum work as history grows; the cost is listed
in Known limits. Untested hypothesis for the cause: per-statement partition
routing and the foreign-key check against `workflow_runs` on every insert;
`plan_cache_mode` and fewer partitions are what I would try next.

### D-6.4 Archiving moves finished runs to archive tables
`ArchiveRuns(older_than, batch)` moves finished runs and their events,
signals and task rows in one transaction per batch (`FOR UPDATE SKIP LOCKED`
so replicas can share the work), via a data-modifying CTE. The history trigger
permits `DELETE` only when the transaction sets `rewind.archiving = 'on'`.
Archived runs remain readable (`GetRun`/`GetHistory` fall back to the archive),
and forks may outlive an archived source (lineage is no longer a foreign key).
Triggered by `rewind archive --older-than 24h` or periodically with
`REWIND_ARCHIVE_AFTER`. Not implemented: exporting archives off Postgres
(object storage), or deleting them.

### D-6.5 Multiple task queues: already in the design, now tested
Every task row has a queue; workers poll one queue; starts choose one. Step 6
adds tests that a worker never receives another queue's tasks and that
backpressure is per queue, and `loadgen -queue a,b` spreads load over queues.

---

## After Step 7 — A UI for other people

### D-8.1 One UI with two entry points, not two apps

The debugger became the control panel (filters, start any workflow, signal,
cancel, archive) and gained a "Try the agent" page aimed at people who have
never heard of durable execution. Both are routes in the same Vite app and use
the same JSON API, so the playground's "change result" is the same fork call
as the debugger's "Edit output & replay". The playground hides the event
model: a run is shown as a conversation, and only tool calls and
tool-choosing LLM calls appear as steps.

### D-8.2 Public demo mode is a guard in front of the HTTP API, not auth

A public demo needs to be open (no sign-up) but not abusable. `PublicConfig`
wraps the HTTP mux: an allowlist of workflow types and the default queue for
starts, a per-IP token bucket on writes, a 16 KiB body cap, and archiving
refused. It deliberately does not add accounts. The real protection is the
deployment (`docker-compose.demo.yml`): the worker is pinned to the mock LLM
so a visitor can't cause spend, and gRPC (unguarded) and Postgres are not
published. Rejected: an admin token for the dashboard. It's easy to add, but
it would have to be stored in the browser, and a demo whose dashboard is
read-only for strangers would hide the main feature (forking). The trade-off
is written down in the README: every visitor sees every run.

`X-Forwarded-For` is honoured only with `REWIND_TRUST_PROXY=1`. Otherwise a
client could rotate the header to dodge the rate limit.

## Bug log

Real bugs found while building, in the order they were found.

| # | Step | Symptom | Root cause | Fix |
|---|------|---------|------------|-----|
| B-1 | 1 | `TestDurableTimerSurvivesWorkerRestart`: task `run_at` was 0.4µs earlier than `fire_at` in history | Go times carry nanoseconds. `fire_at` went into JSON with nanoseconds; `jobs.run_at` (timestamptz) keeps microseconds. The task could wake fractionally before `fire_at`, see the timer not due, and park again: one wasted wake-up per timer | Truncate the engine clock to microseconds (`newClock`, `internal/engine/engine.go`) |
| B-2 | 1 | (tooling) DECISIONS.md truncated to 0 bytes while editing | A Python edit script on Windows used the cp1252 default encoding and failed on a non-ASCII character after opening the file for writing | Restored from git; all scripted edits now run with `PYTHONUTF8=1`. Not a product bug, logged for honesty |
| B-3 | 2 | `TestFrozenWorkerStaleWriteIsRejected`: the resumed stale worker's write failed with `context canceled` instead of a fencing rejection | `Store.inTx` created a detached write context but the transaction callbacks closed over the caller's context. The heartbeat had already cancelled that context, so the write died locally before reaching the fencing check. Safe by accident, but it meant (a) the fencing path was not what protected us and (b) legitimate writes after a cancellation could fail the same way | `inTx` now passes its write context into the callback (`fn(ctx, tx)`), and the test asserts the rejection reason is `lease lost` |
| B-4 | 2 | (tooling) SIGSTOP test timed out: worker never printed its hold marker | A scripted edit that added the hold point to the test worker silently did not apply (escaped `\n` in the search string did not match); the build used the old code | Applied the edit with an exact-match tool; the test caught it, which is what tests are for |
| B-5 | 3 | The LISTEN/NOTIFY wake-up never worked: notifier logged `unrecognized configuration parameter "pool_max_conns"` every second; long polls still returned work, so nothing visibly failed | The notifier opened its dedicated connection with `pgx.Connect(url)`. The URL carried pool-only parameters (`pool_max_conns`), which plain `pgx.Connect` forwards to Postgres as run-time settings. Worse, `TestPollIsWokenByNotify` passed anyway: each failed reconnect calls `wakeAll()`, which woke the poller | Parse with `pgxpool.ParseConfig` and connect with its `ConnConfig`. The test now also asserts `Notifier.Received() > 0`, so it can only pass via a real notification |
| B-6 | 4 | **Found by the 15-minute chaos run** (run `20261127-123649`, seed 1795763209260145200): 3599 of 3600 runs completed; `chaos-002878` stayed `running` forever. Ledger: steps s1, s2 executed, then nothing, although the harness had sent its signal | `ConsumeSignal` was not idempotent on retry. Postgres was SIGKILLed and then the server was SIGKILLed right while the worker's `ConsumeSignal` was in flight: the transaction (mark signal consumed + append `SignalReceived`) committed but the reply was lost. The SDK retried; the inbox no longer had an unconsumed signal, so the server said "not found", and the worker parked the run until a signal that would never come. Step 3 had made `RecordEvent` idempotent but missed this RPC | `consumeSignal` first checks whether event `seq` already exists with the caller's lease token and is the `SignalReceived` for that command; if so it returns that delivery. Regression test `TestConsumeSignalRetryIsIdempotent` failed before the fix and passes after. Chaos re-run afterwards (see Step 4 results). The harness now dumps the run, task row, history and signals of any unfinished run before tearing the stack down |
| B-7 | 4 | (benchmark tooling) First benchmark run: every StartWorkflow failed, and the results file showed 0 throughput with no explanation | Two problems. (1) `loadgen` read `REWIND_ADDRESS`, which the shared server image sets to `localhost:7233` for the CLI, so it dialled itself. (2) `docker compose build` skips services behind a profile, so the `loadgen` image was not rebuilt and a fix didn't take effect. Also `loadgen` did not print its errors | Set `REWIND_ADDRESS: server:7233` on the loadgen service; `scripts/bench.sh` builds with `--profile bench`; loadgen logs the first three start errors. The broken results files were deleted, not published |
| B-8 | 6 | **Found by the Step 6 load test.** Throughput *fell* as load rose: 200/s sustained, but 300/s offered → 104/s completed, 600/s → 8/s | Every workflow start committed a `pg_notify` (Step 3 trigger). Postgres serialises the commit of notifying transactions behind a database-wide lock held through the WAL flush; `pg_stat_activity` showed 20–26 of 32 server connections waiting on `Lock: object` in `COMMIT`. Starts hogged the pool and starved the worker RPCs that complete runs | Trigger dropped (migration 0006); in-process targeted wake-ups plus one coalesced cross-server NOTIFY per queue per 50 ms (D-6.1). 300/s: p99 38.8 s → 223 ms |
| B-9 | 6 | **Found by the Step 6 load test** (after B-8): beyond ~350/s, throughput degraded and Postgres CPU hit 5–7 cores | The claim query's `OR` made Postgres scan and sort the entire backlog per claim (6.4 ms at 20 000 pending; O(backlog)) | Split into two index-ordered `LIMIT` scans (D-6.1b): 0.055 ms at the same backlog; sustained capacity 345/s → 400/s, overload plateaus instead of collapsing |
| B-10 | 6 | (benchmark process) Two Step 6 "before" runs produced garbage numbers | The first ran while I was running Go tests on the same machine; the second overlapped a load-generator container left over from a stopped run, both driving the same compose project | Both result sets were deleted; all published numbers come from runs on an otherwise idle machine, run one at a time, from a clean clone for the "before" commit |
