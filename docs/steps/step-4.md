# Step 4 — Chaos testing and benchmarks

**Goal:** a chaos harness that randomly kills workers and restarts the server
and Postgres, an automatic checker for the guarantees (no lost workflows, no
finished step re-run), a load generator, and repeatable benchmarks for
throughput and p99 latency that avoid coordinated omission.

**Done when:** a chaos run of at least 15 minutes passes, the bugs it found are
fixed and logged in DECISIONS.md, and the benchmark script produces a results
file. ✅ (results below)

---

## 1. Concepts

**Chaos testing.** Unit tests check the failure cases you thought of. Chaos
testing runs realistic load while breaking things at random — in combinations
and at moments nobody planned — and then checks invariants. Its value depends
entirely on the *checker*: a chaos run that only checks "nothing crashed"
proves little.

**Invariants, not outputs.** The checker doesn't compare logs line by line. It
checks properties that must hold no matter what happened:
1. every started workflow finished with the result its input determines;
2. every history is well-formed (contiguous sequence numbers, one start, one
   terminal event at the end, at most one completion per command);
3. no step that had finished was executed again;
4. each run received exactly one signal;
5. no task ended up dead-lettered.

**Making invariant 3 checkable.** "Executed again" must be distinguished from
the allowed at-least-once re-execution (crash after the side effect, before the
save). The trick uses fencing tokens: each `StepCompleted` records the lease
token T of the task that wrote it, and each execution reports its token to a
ledger. Fencing guarantees any task with token > T was claimed *after* the
completion was committed, so it saw the completed step in history and must not
have executed it. Executions with tokens < T are the allowed window. No clock
comparisons are needed.

**Coordinated omission** (Gil Tene's term). A load generator that sends a
request, waits for the response, then sends the next one slows down when the
server slows down — so it takes *fewer* samples during exactly the periods
when latency is bad, and the reported p99 looks great. The fix: decide the
send times in advance (open-loop, constant arrival rate), send each request at
its scheduled time regardless, and measure latency from the *scheduled* time.

**p99, throughput, sustainability.** Throughput alone is meaningless without
latency: any system can "handle" 10× its capacity if you let the queue grow
forever. A rate counts as *sustained* here only if everything finished, nothing
errored, and completions kept up (≥ 95% of the arrival rate).

## 2. Design

```
 go run ./cmd/chaos                                  docker-compose.chaos.yml
 ┌──────────────────────────────┐   gRPC :37233     ┌──────────────────────────┐
 │ load: start "chaos" runs at  │ ────────────────► │ server                   │
 │   4/s (client-chosen ids),   │                   │   │                      │
 │   send each a "go" signal    │                   │ postgres (fsync on)      │
 │ faults every 2–8 s:          │  docker kill/     │   │                      │
 │   kill/pause worker,         │  pause/start      │ worker ×3 (TypeScript)   │
 │   kill server, kill postgres │ ────────────────► │   steps POST to ledger ──┼──┐
 │ ledger (HTTP :38080) ◄───────┼───────────────────┼──────────────────────────┘  │
 │ checker (internal/check)     │ ◄── SQL :35433 ───┘ ◄───────────────────────────┘
 └──────────────────────────────┘
```

The chaos workflow: `s1, s2, waitForSignal("go"), s3, sleep(100–2000 ms), s4, s5`,
result `"<id>|1|2|g<k>|3|4|5"` where k is the signal's value — so the result
depends on every step *and* on the signal being delivered exactly once.

```
 ./scripts/bench.sh                                  docker-compose.bench.yml
 loadgen (container) ── open-loop starts at t0 + i/rate ──► server ──► postgres
        │                                                     ▲
        └── after each phase: SELECT completed_at, input.t0 ──┘    workers ×4
            latency = completed_at − intended start
```

## 3. Files to read, in order

1. `internal/check/check.go` — the invariants. Then `check_test.go`, which
   proves each violation type is detected.
2. `loadtest/worker/src/main.ts` — the `chaos` and `bench` workflows; the
   ledger call inside each chaos step.
3. `cmd/chaos/main.go` — `load` (retries with client-chosen ids),
   `injectFaults` (the menu and weights), settle phase, report writing.
4. `docker-compose.chaos.yml` — no restart policies (the harness controls
   timing), Postgres durability at defaults.
5. `cmd/loadgen/main.go` — `runPhase`: the open-loop schedule, latency from
   intended time, sustainability rule, `pct` (nearest-rank).
6. `scripts/bench.sh`, `docker-compose.bench.yml`.

## 4. Failure cases exercised

| Fault | What must happen |
|---|---|
| Worker SIGKILLed mid-step | Lease expires; another worker resumes; the step may re-run (allowed) but a completed step never does |
| Worker frozen 1.5x its lease, then thawed | Another worker takes over; the zombie's writes are fenced (`lease lost`) |
| Server SIGKILLed | Workers retry; harness retries starts (`ALREADY_EXISTS` = first try worked) and signals |
| Postgres SIGKILLed | Crash recovery from WAL; committed events survive; server and notifier reconnect |
| Faults overlapping on different components | Same guarantees |

## 5. Results and how they prove the guarantees

Commands:

```bash
go run ./cmd/chaos -duration 15m          # chaos run + automatic check (exit code 1 on any violation)
./scripts/bench.sh                        # default sweep; results in bench/results/
```

### Chaos runs (15 minutes each, 4 workflows/s, faults every 2–8 s)

| run | faults injected | runs | result |
|---|---|---|---|
| `chaos-results/20261127-123649` | 166 (26 Postgres SIGKILL, 48 server SIGKILL, 69 worker SIGKILL, 23 worker freezes) | 3600 started, 3599 completed | **FAIL**: 1 run stuck forever → bug B-6 |
| `chaos-results/20261127-130001` (after fixing B-6) | 178 (26 / 54 / 62 / 36) | 3600 started, 3600 completed with the expected result | **PASS** |

The passing run checked 36 000 history events and 18 000 step completions
against 18 110 recorded step executions: 0 lost runs, 0 wrong results,
0 history violations, 0 finished steps re-run, 0 signal violations, 0
dead-lettered tasks. 110 executions fell in the allowed at-least-once window
(a worker died or was frozen after starting a step and before its result was
committed; the step ran again under a later lease and its result was recorded
once).

**What the first run found (B-6).** `ConsumeSignal` was not idempotent:
when Postgres and then the server were killed while a worker's signal delivery
was in flight, the delivery committed but the reply was lost; the retry found
the inbox empty and the worker parked the run forever. The ledger showed
steps s1 and s2 executed and nothing after, and the fault log showed a
Postgres kill and a server kill within 4 s of the run's signal. A regression
test reproduced it deterministically before the fix
(`TestConsumeSignalRetryIsIdempotent`). Full write-up in DECISIONS.md.
A further 15-minute run is recorded in the README (Step 7).

### Benchmark baseline (`bench/results/bench-20261127-080146-baseline.md`)

Workflow `bench` (3 trivial steps → 1 poll, 3 recorded events, 1 completion
per run), 60 s per rate, first 10 s excluded, 4 TypeScript workers ×32
concurrent tasks, one server, Postgres with fsync on. Machine: Intel i7-1255U
laptop (12 logical CPUs, 8 GB visible to Docker), Docker Desktop on Windows
(WSL2). Everything — Postgres, server, workers, load generator — shares
that laptop.

| target/s | throughput/s | p50 ms | p99 ms | p99.9 ms | max ms | sustained |
|---:|---:|---:|---:|---:|---:|:--|
| 25 | 25.0 | 26.7 | 59.1 | 70.8 | 78.5 | yes |
| 50 | 49.9 | 41.8 | 166.1 | 198.0 | 213.0 | yes |
| 100 | 100.0 | 175.1 | 436.3 | 515.5 | 552.1 | yes |
| 150 | 149.9 | 236.7 | 349.4 | 376.9 | 389.9 | yes |
| 200 | 199.9 | 426.3 | 696.7 | 765.3 | 782.1 | yes |
| 300 | 108.5 | 35 589 | 37 838 | 37 891 | 37 925 | **no** |
| 400 | 55.2 | 73 354 | 76 068 | 76 092 | 76 132 | **no** |

Reading it: up to 200 workflows/s everything finishes and p99 stays under a
second. Past that the system does not plateau, it **collapses**: at 300/s it
completes *fewer* workflows per second (108) than it did at 200/s, and latency
grows for the whole phase (the backlog never drains). Finding and fixing that
is Step 6.

Honesty note: this baseline was produced from the working tree on top of
commit `965d289` (the file records that commit), which already contained
the Step 4 code committed next. Step 6 re-runs the baseline at a recorded
commit before changing anything.

## 6. Interview questions

**Q: How do you know your chaos test would catch a bug?**
The checker has tests that feed it hand-built violating data — a completed step
executed under a later token, two completions for one command, a lost run, a
wrong result, a second terminal event — and assert each is reported. And the
chaos workflow's result depends on every step and the signal, so a skipped or
duplicated step changes the result.

**Q: Why not just count executions per step and require 1?**
Because 2 is legitimate when a worker dies after the side effect but before
saving. The lease token comparison separates that from a real re-run without
relying on clocks.

**Q: Why kill Postgres with SIGKILL rather than stop it?**
`docker stop` sends SIGTERM and Postgres shuts down cleanly. SIGKILL forces
crash recovery from the WAL, which is what a power cut or OOM kill does. It
tests that every acknowledged write was really durable.

**Q: What is coordinated omission and how did you avoid it?**
Closed-loop load generators stop sending while waiting on slow responses, so
slow periods are under-sampled. `loadgen` uses a precomputed schedule and
measures from the scheduled time, so queueing delay is counted.

**Q: Where do the timestamps come from? Isn't clock skew a problem?**
Completion time is `clock_timestamp()` inside the completing transaction; the
intended start time is computed by `loadgen`. Both run in containers on the same
Docker host and share the kernel clock.

**Q: What limits throughput?** See Step 6: the load test there finds what broke
first and what was changed.

**Q: How would you make chaos runs reproducible?**
The fault schedule is seeded and recorded (`-seed`), but the system's timing
isn't deterministic. Full reproducibility needs deterministic simulation
(FoundationDB-style), which would mean controlling time, scheduling and I/O
inside one process — a much bigger project.
