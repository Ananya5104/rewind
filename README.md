# Rewind

**A durable execution engine on PostgreSQL, with a time-travel debugger for AI agents.**

Write a workflow as ordinary code — in TypeScript or Go — and Rewind runs it to
completion through worker crashes, server restarts and database restarts,
without re-running steps that already finished. Every step's result is an
event in an append-only history in Postgres. Because the history is complete,
you can rewind an AI agent's run to any step, change what that step returned,
and replay from there: the earlier LLM calls are reused from history, not paid
for again.

```ts
// simplified from examples/worker/src/agent/agent.ts
export const agent = defineWorkflow('agent', async (ctx, input: { question: string }) => {
  const messages = [{ role: 'user', content: input.question }];
  for (let turn = 1; ; turn++) {
    const res = await ctx.step(`llm-${turn}`, () => llm.complete({ messages, tools }));  // durable
    if (res.stop_reason !== 'tool_use') return answerOf(res);
    for (const use of toolUses(res))
      results.push(await ctx.step(`tool-${turn}-${use.name}`, () => runTool(use)));      // durable
    ...
  }
});
```

Built as a learning/portfolio project in eight steps; each step has a write-up
in [`docs/steps/`](docs/steps/) and every design choice and bug is in
[`DECISIONS.md`](DECISIONS.md).

---

## Architecture

```
                         ┌───────────────────────────── rewind-server (Go, stateless) ─────────────────────────────┐
 rewind CLI ──gRPC──────►│ gRPC API :7233                                   HTTP :7280                           │
 TS/Go clients ─────────►│  Start/Signal/Cancel/Fork/Archive                 JSON API for the UI                  │
                         │  PollTask (long poll) ◄── wake-ups ── Notifier    + serves the React debugger          │
 TS workers ◄──gRPC─────►│  RecordEvent/ConsumeSignal/Heartbeat/Complete     Admission control (backpressure)     │
 (replay runs here)      │        every write fenced by the task's lease token                                   │
                         └──────────────────────────────────────┬───────────────────────────────────────────────────┘
                                                                │ SQL
                    ┌───────────────────────────────────────────▼──────────────────────────────────────────┐
                    │ PostgreSQL                                                                           │
                    │  jobs              one task row per run: lease owner, lease_token (fencing), run_at  │
                    │  workflow_runs     status, input, result, fork lineage                              │
                    │  workflow_events   append-only history, hash-partitioned by run_id (8)               │
                    │  workflow_signals  signal inbox                                                       │
                    │  archived_*        finished runs moved out of the hot tables                         │
                    └──────────────────────────────────────────────────────────────────────────────────────┘
```

How a run executes:

1. `StartWorkflow` inserts the run, its `WorkflowStarted` event and its task
   row in one transaction.
2. A worker long-polls; the server claims the task with
   `SELECT … FOR UPDATE SKIP LOCKED`, giving the worker a **lease** (expiry +
   strictly increasing **fencing token**) and the run's full history.
3. The SDK calls the workflow function from the top. Each `ctx.step` /
   `ctx.sleep` / `ctx.waitForSignal` is a numbered command: if history has its
   result, it is returned **without executing**; the first command without a
   result runs live, and its result is appended (fenced) before the code moves on.
4. Waiting (timers, retry backoff, signals) parks the task row with
   `run_at = wake time`; no worker is held.
5. If a worker dies, its lease expires and another worker replays the run.
   If a worker was only paused and wakes up later, its writes are rejected:
   its token is no longer current.

Time travel: `ForkRun(run, command N, edited output?)` creates a new run whose
history is the original's events for commands `0..N-1` (marked as copied),
optionally plus an edited result for N. Replay reuses everything copied and
runs the rest live.

## Quickstart

Requirements: Docker with Compose (Docker Desktop on Windows/macOS; on
Windows run the shell commands from WSL2 or Git Bash).

```bash
git clone <this repo> rewind && cd rewind
docker compose up -d --build                       # Postgres, server, example TypeScript worker
docker compose exec server rewind start greet '{"name":"Ada"}' --wait
#  -> completed "HELLO, ADA!"   (two steps around a 3 s durable timer)

open http://localhost:7280                          # the time-travel debugger
./scripts/debugger-scenario.sh                      # break an AI agent, fix it by forking, report reuse
```

Try a crash: start `greet`, and within 3 s run
`docker compose kill -s SIGKILL worker && docker compose up -d worker`. The run
finishes; `rewind show <id>` shows the first step was recorded once and the
timer survived. (`scripts/quickstart-check.sh` automates exactly this from a
fresh clone.)

The sample AI agent uses a deterministic **mock LLM** by default (no key, no
cost). To use Claude: `LLM_PROVIDER=claude ANTHROPIC_API_KEY=sk-... docker compose up -d`
(model `claude-opus-5-5`, key read from the environment).

Ports: 7233 (gRPC), 7280 (UI/HTTP), 15433 (Postgres). Override with
`REWIND_GRPC_PORT`, `REWIND_HTTP_PORT`, `REWIND_PG_PORT`. (Some Windows
machines reserve port ranges in the 50000s; these defaults avoid them.)

CLI: `rewind start | list | show | signal | cancel | fork | archive | health`
(run it inside the server container as above, or `go run ./cmd/rewind --addr localhost:7233 ...`).

## The web UI

`http://localhost:7280` has two parts:

- **Try the agent** (`#/try`): ask the sample travel agent a question and watch
  each LLM call and tool call arrive as a step. Then change any step's result
  (or re-run it) and the agent replays from there, reusing the earlier steps.
  The currency tool has a planted bug (`FX_BUG`); the page points it out and
  offers a one-click fix-and-replay.
- **Runs** (`#/runs`): the control panel. Status tiles and recent failures;
  runs filtered by status, workflow type or id; **New run** starts any
  workflow type with JSON input; each run has its timeline with the rewind
  scrubber, fork/edit-and-replay, side-by-side compare, **Send signal** and
  **Cancel run**; **Archive…** moves finished runs out of the hot tables.

The UI talks to the server's JSON API (`internal/server/http.go`):
`GET/POST /api/runs`, `GET /api/runs/{id}`, `POST /api/runs/{id}/fork|signal|cancel`,
`POST /api/archive`, `GET /api/config`. For UI development: `cd ui && npm run dev`
(Vite, proxying `/api` to `localhost:7280`).

### Public demo mode

To let people try it over the internet without a login:

```bash
docker compose -f docker-compose.yml -f docker-compose.demo.yml up -d --build
```

This sets `REWIND_PUBLIC_MODE=1` on the server, pins the worker to the mock
LLM (so visitors can never spend API credits), publishes only the HTTP port,
and archives finished runs after an hour. In public mode the HTTP API:

| Setting | Default | Effect |
|---|---|---|
| `REWIND_PUBLIC_WORKFLOWS` | `agent,greet` | the only workflow types visitors may start (default queue only) |
| `REWIND_PUBLIC_RATE_PER_MIN` / `REWIND_PUBLIC_BURST` | `20` / `10` | token bucket for write requests, per client IP (reads are not limited) |
| `REWIND_TRUST_PROXY` | `0` | take the client IP from `X-Forwarded-For`; set to `1` only behind a proxy that overwrites it |
| (fixed) | 16 KiB | maximum request body |
| (fixed) | | `POST /api/archive` is refused |

It does not authenticate anyone, and every visitor sees every run. Don't put
private data in a public demo or connect it to a real LLM. Serve it behind a
TLS-terminating reverse proxy, and don't expose the gRPC port, which has no
public-mode guard.

## Guarantees

What the engine guarantees, and what proves it:

| Guarantee | Evidence |
|---|---|
| A started run is never lost: it completes, fails or is cancelled, through crashes of workers, server and Postgres | chaos runs (below); `TestFiveStepWorkflowKilledAtEveryBoundary`; `TestTypeScriptWorkflowSurvivesWorkerCrashAndServerRestart` |
| A step whose result was recorded is never executed again by that run | chaos checker (lease-token rule, `internal/check`); crash tests count executions |
| Two workers never advance one run at the same time while a lease is active | `TestWorkerProcessesNeverOverlapLeases` (6 processes, DB-clock audit) |
| A worker that lost its lease (paused, partitioned) cannot write | `TestFrozenWorkerStaleWriteIsRejected` (SIGSTOP/SIGCONT; rejected by fencing, not by the primary key) |
| History is append-only | trigger; `TestHistoryIsAppendOnly` |
| Code that no longer matches a run's history is detected; nothing is written | `TestChangedWorkflowCodeIsDetectedWithoutCorruptingHistory` (5 variants), TS equivalents |
| Signals are delivered to a run exactly once, in order | `TestSignalsSentEarlyAreBufferedAndDeliveredInOrder`, `TestConsumeSignalRetryIsIdempotent`, chaos signal check |
| Timers and retries are durable (no worker held, survive restarts) | `TestDurableTimerSurvivesWorkerRestart`, `TestStepRetriesAreDurable` |

**Not guaranteed — at-least-once steps.** If a worker crashes after a step's
side effect but before its result is saved, the step runs again. No engine can
make an arbitrary external call exactly-once. Steps get a stable
`idempotencyKey` (and the lease token) to pass to downstream systems;
`TestCrashAfterSideEffectBeforeSaveReRunsStep` demonstrates both the re-run
and the deduplicated side effect. The chaos runs below count these allowed
re-executions.

## Results

All numbers come from scripts in this repo; the raw output files are committed.

### Chaos testing — `go run ./cmd/chaos -duration 15m`

Starts 4 workflows/s (5 steps + signal + timer each) while injecting a fault
every 2–8 s: SIGKILL a worker, freeze a worker past its lease (`docker pause`),
SIGKILL the server, SIGKILL Postgres. Then checks every run from recorded data.

| Run (`chaos-results/…`) | Code | Faults | Runs | Verdict |
|---|---|---|---|---|
| `20261127-123649` | Step 4 | 166 (26 Postgres kills) | 3600 → 3599 completed | **FAIL** → found bug B-6 (signal delivery retry not idempotent) |
| `20261127-130001` | B-6 fixed | 178 (26 Postgres kills) | 3600 / 3600 | **PASS**: 0 lost, 0 wrong results, 0 history violations, 0 finished steps re-run; 110 allowed re-executions |
| `20261127-144852` | Step 6 | 169 (22 Postgres kills) | 3599 / 3599 | **PASS**: same checks; 72 allowed re-executions |

### Throughput and latency — `./scripts/bench.sh`

Open-loop load (no coordinated omission: latency is measured from each run's
*scheduled* start time), workflow with 3 trivial steps, 60 s per rate, first
10 s excluded. One laptop runs everything: Intel i7-1255U, 12 logical CPUs,
8 GB for Docker Desktop on Windows (WSL2), Postgres with fsync on, 1 server,
4 TypeScript workers × 32 concurrency. **These are single-machine numbers
for this laptop, not a claim about production capacity.**

| offered wf/s | before Step 6: completed/s, p99 | after Step 6: completed/s, p99 (rejected) |
|---:|---|---|
| 100 | 99.7, 462 ms | 100.0, 39 ms |
| 200 | 199.9, 824 ms | 200.0, 58 ms |
| 300 | 103.9, 38.8 s | 300.0, 85 ms |
| 400 | 47.6, 72.8 s | 391.3, 280 ms (453 rejected) |
| 600 | 8.1, 18 528 unfinished | 402.3, 320 ms (11 557 rejected) |
| 800 | — | 394.7, 330 ms (24 040 rejected) |

Files: [`bench/results/bench-20261127-083001-s6-before.md`](bench/results/bench-20261127-083001-s6-before.md),
[`bench/results/bench-20261127-091744-s6-after-all.md`](bench/results/bench-20261127-091744-s6-after-all.md).
What broke and what changed (NOTIFY serialising commits; the claim query
scanning the whole backlog; backpressure) is in
[`docs/steps/step-6.md`](docs/steps/step-6.md).

### Time-travel debugger — `./scripts/debugger-scenario.sh`

The sample agent answers "What's the weather in Paris, and how much is 100 USD
in EUR?" — wrongly (108.70 EUR), because its currency tool has a deliberate
bug. The script finds the faulty tool step in the timeline, forks the run from
it with the corrected output, and the fork answers 92.00 EUR. From the fork's
recorded events: **3 LLM calls, 2 reused from the original run, 1 executed
live**; 1 tool call reused; 1 step edited.

## Running the tests

```bash
./scripts/test-go.sh                    # all Go tests, in a Linux container (needs only Docker)
./scripts/test-go.sh ./internal/queue/... -run Kill -count=5 -v    # any go test flags
cd sdk/ts && npm test                   # TypeScript SDK (needs Node 24 and `npm ci` at the root)
cd examples/worker && npm test          # sample agent
cd ui && npm ci && npm test             # UI view-model
./scripts/quickstart-check.sh           # README quickstart from a fresh clone, with a worker crash
```

`test-go.sh` starts a throwaway Postgres (port 15432) and runs `go test` inside
a Go+Node container, because the crash tests use real POSIX signals (SIGKILL,
SIGSTOP) and the end-to-end tests start real TypeScript workers. Each test
creates its own database. Results at the last commit: 56 Go test functions
(queue 9, engine 25, server 11, checker 8, end-to-end 3) and 24 TypeScript
tests (SDK 14, agent 3, UI 7), all passing; crash and concurrency tests were
repeated 5× when their step was built.

Other scripts: `go run ./cmd/chaos -duration 15m` (chaos), `./scripts/bench.sh`
(benchmarks; flags such as `-rates 100,200 -duration 30s` pass through),
`./scripts/diagnose.sh <rate>` (where time goes under load),
`./scripts/archive-check.sh` (archiving measurement).

## Repository map

| Path | What |
|---|---|
| `internal/queue` | Step 0: job queue — leases, SKIP LOCKED, fencing, backoff, dead letters |
| `internal/engine` | Steps 1–2, 5, 6: history store, replay (`Step`/`Sleep`/`WaitSignal`), fencing, heartbeats, nondeterminism, signals, cancel, fork, archive; the in-process Go worker |
| `internal/server`, `cmd/rewind-server` | Step 3, 6: gRPC + HTTP server, long polls, wake-ups, admission control |
| `proto/rewind/v1` | the API |
| `sdk/ts` | Step 3: TypeScript SDK (replay engine, worker, client) |
| `cmd/rewind` | CLI |
| `internal/check`, `cmd/chaos`, `cmd/loadgen`, `loadtest/worker` | Step 4: guarantee checker, chaos harness, load generator |
| `examples/worker` | sample workflows: `greet`, the AI `agent` (Claude or mock), the debugger scenario |
| `ui` | Step 5: React time-travel debugger |
| `docs/steps/step-N.md` | per-step learning notes; `docs/demo-script.md`; `docs/blog-draft.md` |

## Known limits

Honest list of what this is not, and what was measured to be a problem:

- **Single Postgres.** Throughput is bounded by one database (~400 trivial
  workflows/s on the test laptop; each workflow costs ~6 commits). No sharding.
- **Partitioning costs latency on one node.** Hash-partitioning the event
  table added ~200 ms to p99 at 400/s (three runs each way) with no throughput
  change. Kept because it was required and bounds per-partition maintenance;
  cause not established.
- **Backpressure refuses some work at capacity.** At exactly 400/s about 1.7%
  of starts were rejected (bursts trip the concurrent-start cap). Clients must
  retry `RESOURCE_EXHAUSTED`.
- **Full history per task.** Every task ships and replays the whole history
  (no sticky caching, no continue-as-new). Long-running loops make tasks O(n).
- **Workflow versioning.** Changing a workflow's steps mid-run is *detected*
  (run blocked with a clear error), but there is no versioning API to evolve
  in-flight runs; you must deploy compatible code.
- **Nondeterminism detection compares kind and name only**, not step inputs.
- **Signals are at-least-once at the API**: a retried `SignalWorkflow` after an
  ambiguous failure can enqueue a duplicate (each delivered signal is consumed
  once; the duplicate waits in the inbox). No signal idempotency keys.
- **Cancellation is cooperative**, no compensation hooks. A Go step that
  ignores its context delays cancellation until it returns; in TypeScript the
  step's promise is abandoned but keeps running in the background.
- **Time travel reuses the history prefix only**: LLM calls after the fork
  point run live even if identical to the original's. Only step results can be
  edited (not timers or signals).
- **No auth or TLS** on the gRPC or HTTP API.
- **UI tested by unit tests of its logic plus a manual browser check**, not by
  automated end-to-end UI tests.
- **Crash tests need Linux** (SIGKILL/SIGSTOP); on Windows they run through
  `scripts/test-go.sh` in a container. `go test ./...` directly on Windows
  compiles and runs only the non-signal tests.
- **Wake-up latency for timers** and for tasks made runnable outside this
  server's API is up to the 500 ms poll fallback.
- **Benchmarks are from one laptop** running every component at once.

## Learning path

Read `docs/steps/step-0.md` through `step-6.md` in order; each lists the files
to read in order, the failure cases, how the tests prove the guarantees, and
interview questions. `DECISIONS.md` has every design choice with alternatives
and the bug log (10 entries, including those found by chaos and load tests).
