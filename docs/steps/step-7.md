# Step 7 — Packaging

**Goal:** a README with an architecture diagram, quickstart, guarantees, known
limits and real benchmark results; a script for a 2-minute demo video; a draft
blog post on the hardest bugs.

**Done when:** a fresh clone can follow the README to run the tests, the chaos
run, the benchmarks and the debugger demo. ✅ (verification below)

---

## 1. What was produced

| File | Purpose |
|---|---|
| `README.md` | Architecture diagram and execution walk-through, quickstart, guarantees with the test that proves each, results (chaos, benchmarks, debugger), how to run every test and script, repository map, known limits, learning path |
| `docs/demo-script.md` | 2-minute video script with exact commands: kill a worker → recover; break the agent → rewind → edit → replay → compare |
| `docs/blog-draft.md` | Draft post on the five most instructive bugs (B-6, B-3/B-5, B-8, B-9, B-10) |
| `scripts/quickstart-check.sh` | Automates the quickstart from a fresh clone, including a worker kill |

Principles for the README: every number links to a committed results file
produced by a script; every guarantee names the test that checks it; limits
include the things measured to be bad (partitioning latency, rejections at
capacity), not just missing features.

## 2. How "a fresh clone can follow the README" was verified

From a fresh `git clone` of the final commit into an empty directory,
following only the README:

| README section | Command | Result |
|---|---|---|
| Quickstart | `docker compose up -d --build`, `rewind start greet … --wait` | `completed "HELLO, ADA!"` |
| Demo script | the kill-a-worker sequence from `docs/demo-script.md` | run survived SIGKILL; step 1 recorded once; timer fired under a new lease token |
| Quickstart | `./scripts/quickstart-check.sh` | `QUICKSTART OK (worker killed mid-run; first step ran once)` |
| Quickstart | `./scripts/debugger-scenario.sh` | `SCENARIO PASSED` (2 LLM calls reused, 1 live) |
| Quickstart | browser at `http://localhost:7280` | runs list and timeline served by the server image |
| Running the tests | `./scripts/test-go.sh` | all 5 Go packages `ok` |
| Running the tests | `npm ci` then `npm test` in `sdk/ts`, `examples/worker`; `ui` | 14 / 3 / 7 passing |
| Chaos | `go run ./cmd/chaos -duration 2m` (shortened; full 15-minute runs are in `chaos-results/`) | `PASS`: 479/479 runs, 22 faults (5 Postgres kills), 0 violations |
| Benchmarks | `./scripts/bench.sh -rates 50,100 -duration 20s -warmup 5s -label verify` | `bench-…-verify.{json,md}` written; 50/s p99 35 ms, 100/s p99 49 ms, both sustained |

Verified on commit eea635a from a fresh clone in an empty directory, with no other stack running (Windows 11, Docker Desktop, Git Bash).

## 3. Interview questions about the project as a whole

**Q: Walk me through what happens when a worker crashes mid-workflow.**
Its lease on the run's task row expires (nobody has to detect the crash).
Another worker's long poll claims the row with `FOR UPDATE SKIP LOCKED`, gets a
new, larger fencing token and the full history, and replays the workflow from
the top: recorded steps return their results without executing; the first
unrecorded step runs. If the crash happened after a side effect but before the
save, that step runs again — at-least-once — which is why steps get an
idempotency key.

**Q: What is the most important invariant and how do you enforce it?**
Only the current lease holder can write a run's history. Every write locks the
task row and checks the lease token in the same transaction; a stale worker's
write is rolled back. Proven with SIGSTOP/SIGCONT in a test that ensures the
primary key alone could not have caught it, and by the chaos checker's
token-based "no finished step re-run" rule.

**Q: How do you know it works?**
Unit and integration tests against real Postgres, crash tests with real
signals, and a chaos harness with an independent checker whose own tests show
it detects each violation. The first 15-minute chaos run found a real bug; the
fix has a regression test, and later runs pass.

**Q: What would you build next?**
Sticky execution (cache replayed state on workers), workflow versioning,
signal idempotency keys, auth/TLS, sharding by run id, and automated UI tests.
