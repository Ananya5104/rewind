# Step 3 — Engine server and TypeScript SDK

**Goal:** a standalone Go server (gRPC + protobuf), workers that long-poll it,
a TypeScript SDK, and a CLI to start, list and inspect runs.

**Done when:** a workflow written in TypeScript survives both a worker crash
and a server restart, and the quickstart works from a clean clone with
`docker compose up`. ✅

---

## 1. Concepts

**Why a server?** Steps 1–2 ran workflows inside a Go process that talked to
Postgres directly. To support workflows in another language, and to avoid
giving every worker database credentials, the engine becomes a service. The
server owns the database; workers are clients.

**Where does the workflow code run?** On the workers, in the SDK. The server
never executes user code. A worker asks "give me a task", receives the run's
input and full history, replays the code locally (exactly like Step 1), and
for each new command sends one event back. The server's job is persistence,
leases, fencing and scheduling. The SDK's job is replay.

**Long polling.** A worker calls `PollTask` and the server *holds the call
open* (up to `wait_ms`) until a task is available, then answers immediately.
Compared with polling every N ms, it has both low latency and low load.
Internally the server needs to know when a task becomes available without
hammering the database: a Postgres trigger sends `NOTIFY rewind_tasks, <queue>`
when a job becomes runnable; one `LISTEN` connection per server wakes the
waiting calls. Timers coming due don't produce a notification, so waiting
calls also re-check every 500 ms.

**Protobuf/gRPC.** The API is defined once in `proto/rewind/v1/rewind.proto`.
Go code is generated from it. The TypeScript SDK loads the same file at
runtime. Payloads (workflow inputs, step outputs, event bodies) are JSON
strings inside the protobuf messages.

**Surviving a server restart.** The server is stateless: leases, history, the
schedule — everything is in Postgres. When it restarts, a worker's call fails
with `UNAVAILABLE`; the SDK retries with backoff. A subtle case: the server
commits the event and then dies before replying. The retry would hit "event
#n already exists". Since the existing event carries *this task's* lease token
(tokens are unique per claim), the server recognises it as the same write and
returns success.

## 2. Design

```
 CLI / Client ──gRPC──┐                         ┌── Postgres
                      ▼                         │   jobs (+ NOTIFY trigger)
                rewind-server ──────────────────┤   workflow_runs
   PollTask ◄──── (long poll, LISTEN) ──────────┤   workflow_events
   RecordEvent / ConsumeSignal / Heartbeat      │   workflow_signals
   CompleteTask / FailTask   (all fenced)       └──
                      ▲
 TS worker ───gRPC────┘   replay + execute steps locally (sdk/ts)
```

Worker protocol for one task:

```
PollTask(queue, lease_ms) → {token(run, job, lease_token), run, history[], db_now}
  replay workflow code against history
  per new command:   RecordEvent(token, {seq, type, command_id, name, payload})
  per signal wait:   ConsumeSignal(token, name, seq, command_id) → event | not found
  every lease/3:     Heartbeat(token) → {cancel_requested}
  finally one of:    CompleteTask(token, suspend{wake_at | forever})
                     CompleteTask(token, finish{status, terminal event, result})
                     FailTask(token, error)          ← bug / nondeterminism: retry later
any call → FAILED_PRECONDITION "lease lost" → drop the task, do nothing else
```

### Event payloads (shared by Go and TypeScript)

| Event | Payload |
|---|---|
| WorkflowStarted | `{"input": …}` |
| StepCompleted | `{"output": …}` |
| StepFailed | `{"attempt": n, "error": "…", "final": bool, "next_retry_at": "RFC3339"?}` |
| TimerStarted | `{"fire_at": "RFC3339", "duration_ms": n}` |
| TimerFired | `{}` |
| SignalReceived | `{"signal_id": n, "value": …}` |
| WorkflowCompleted | `{"result": …}` |
| WorkflowFailed | `{"error": "…"}` |
| WorkflowCancelled | `{"reason": "…"}` |

## 3. Files to read, in order

1. `proto/rewind/v1/rewind.proto` — the whole API, with comments.
2. `internal/server/server.go` — `PollTask` (claim loop + long-poll wait),
   `buildTask`, `RecordEvent` (which event types workers may write),
   `CompleteTask`, `toStatus` (error → gRPC code mapping the SDK relies on).
3. `internal/server/notifier.go` and `internal/db/migrations/0004_notify.sql`.
4. `internal/engine/store.go` — `Append` (the idempotent-retry rule), `ListRuns`.
5. `cmd/rewind-server/main.go` (startup with DB retry, graceful shutdown) and
   `cmd/rewind/main.go` (CLI).
6. `sdk/ts/src/workflow.ts` — the TS replay engine: `TaskState`,
   `WorkflowContext.step/sleep/waitForSignal`, `runWorkflow`. Compare it side
   by side with `internal/engine/context.go`.
7. `sdk/ts/src/worker.ts` — poll loops, heartbeat, mapping outcomes to RPCs.
8. `sdk/ts/src/transport.ts` — runtime proto loading, retry policy.
9. `examples/worker/` — the sample worker; `docker-compose.yml`, `docker/*.Dockerfile`.
10. Tests: `sdk/ts/test/workflow.test.ts`, `internal/server/server_test.go`,
    `internal/e2e/e2e_test.go` with its fixture `sdk/ts/test/fixtures/e2e-worker.ts`.

## 4. Failure cases handled

| Failure | What happens |
|---|---|
| TS worker SIGKILLed between steps | Lease expires; another worker polls the task and replays; recorded steps are not re-executed |
| Server SIGKILLed with no worker running | All state is in Postgres; restarted server continues where it was |
| Server SIGKILLed while a worker is mid-step | Worker's `RecordEvent` gets UNAVAILABLE; SDK retries until the server is back (within the lease) |
| Server commits an event, dies before replying | Retry finds the event with the caller's token → success, not conflict |
| Postgres restarts | Pool reconnects; notifier reconnects and wakes all pollers; server startup retries until DB is ready |
| Worker's poll is abandoned right after a claim | Server hands the task back immediately |
| Worker writes a terminal/signal event via RecordEvent | `INVALID_ARGUMENT`; those go through CompleteTask/ConsumeSignal |
| Stale token on any worker call | `FAILED_PRECONDITION "lease lost"` |
| Workflow code throws a non-workflow error (bug) | `FailTask`: retried with backoff, history untouched |
| `try { await ctx.sleep(...) } catch {}` in user code | Suspension is a never-settling promise, not an exception; can't be swallowed |

## 5. How the tests prove the guarantees

Run: `./scripts/test-go.sh ./internal/server/... ./internal/e2e/... -count=1 -v`
and `cd sdk/ts && npm test`.

- **`TestTypeScriptWorkflowSurvivesWorkerCrashAndServerRestart` — done-when
  check.** Real server binary + real Node worker processes + Postgres:
  worker 1 runs steps 1–2 and is SIGKILLed at the boundary; the server is
  SIGKILLed and restarted with no worker running; worker 2 takes over and is
  held inside step 4 while the server is SIGKILLed and restarted again.
  Asserts: the run completes with `"ts>1>2>3>4>5"`, each step's `EXEC` line
  (printed by the step function itself) appears exactly once across both
  workers' output, history has 7 events, and steps 2 and 3 were written by
  different lease tokens (worker 1 really was replaced).
- `TestTypeScriptRunCanBeCancelledWhileWaiting` — cancel via gRPC while a TS
  step is running.
- `internal/server/server_test.go`: `TestPollIsWokenByNotify` (fallback set to
  30 s; the poll must return within 2 s, *and* the notifier must have received
  a real notification — see bug B-5), `TestPollTimesOutEmpty`,
  `TestRecordEventRetryIsIdempotent`, `TestStaleTokenGetsLeaseLost` (three
  worker RPCs), `TestWorkersCannotRecordTerminalOrSignalEvents`,
  `TestClientErrorsMapToCodes`.
- `sdk/ts/test/workflow.test.ts`: 14 tests of the TS replay engine with a fake
  transport (replay, retries, timers, Go-written nanosecond timestamps,
  signals, nondeterminism, `try/catch` can't swallow suspension, lease loss).
- **Quickstart — done-when check.** `scripts/quickstart-check.sh` clones the
  current commit into a temp directory, runs `docker compose up --build`,
  starts the `greet` workflow, SIGKILLs the worker container during the
  workflow's sleep, starts it again, and checks the result `"HELLO, ADA!"` and
  that the first step's log line appears exactly once.

The e2e test ran 5 times in a row without failure before this step was committed.

## 6. Interview questions

**Q: Why not let workers write to Postgres directly?**
Credentials and connection counts scale with workers; every language SDK would
reimplement the fenced SQL; schema changes would need coordinated worker
deploys. A server centralises the invariants.

**Q: Why ship the whole history on each task? Isn't that slow?**
It keeps the server stateless and restart-safe. Cost is O(history) per task.
Temporal reduces it with sticky execution (the worker caches the replayed
state and receives only new events); that's an optimisation I left out.

**Q: How does long polling work, and what if a notification is lost?**
`PollTask` claims if possible; otherwise it waits on (a) an in-process channel
closed by the LISTEN goroutine when a NOTIFY for its queue arrives, (b) a
500 ms fallback timer, or (c) its deadline. The channel is obtained *before*
checking the queue so a notification between check and wait isn't missed.
Lost notifications only cost latency.

**Q: The server crashed after committing but before replying. What does the
worker see?**
UNAVAILABLE, then it retries. The retry's insert conflicts on (run, seq), but
the existing row carries the same lease token, which only this task could
have used, so the server returns success.

**Q: How do you keep the Go and TypeScript implementations consistent?**
Same event names and payload shapes (documented table), the server validates
event types, and the replay rules are covered by tests in both languages. A
TS test feeds Go-formatted (nanosecond) timestamps into the TS SDK.

**Q: Why can't user code swallow a suspension in your TS SDK?**
Suspension isn't an exception. The SDK returns a promise that never resolves
and races the workflow against a "halted" promise. Nothing for a `catch` to catch.

**Q: Why JSON inside protobuf?**
User payloads are arbitrary JSON; event payloads must be readable by every
SDK, the CLI and the UI. Protobuf types the envelope; JSON carries the content.

**Q: What would you change for production?**
TLS + auth on the API, sticky execution, history pagination, metrics,
multiple server replicas behind a load balancer (the server is already
stateless; leases and fencing make concurrent servers safe).
