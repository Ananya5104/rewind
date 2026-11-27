# Step 1 — Durable workflows

**Goal:** an append-only event history per workflow run, a step API that saves
each result and skips finished steps after a restart, retry policies, and
durable timers.

**Done when:** a five-step workflow killed at every step boundary still
finishes correctly, and the at-least-once gap (crash after a side effect but
before it's saved) is documented, with idempotency keys as the answer. ✅

---

## 1. Concepts

**Durable execution.** You write a normal-looking function:

```go
func order(ctx *engine.Context, in json.RawMessage) (any, error) {
    receipt, err := engine.Step(ctx, "charge", chargeCard)
    if err != nil { return nil, err }
    if err := engine.Sleep(ctx, "cooling-off", 24*time.Hour); err != nil { return nil, err }
    return engine.Step(ctx, "ship", shipOrder)
}
```

and the engine guarantees it runs to completion even if workers crash,
restart, or are redeployed in the middle — including in the middle of a
24-hour sleep — without charging the card twice.

**Event sourcing.** The state of a run is not stored as "current step = 2".
It is the list of things that happened: `WorkflowStarted`,
`StepCompleted(charge, receipt)`, `TimerStarted(fire_at)`, ... The history is
append-only: never updated, never deleted. Anything else (status, result) is
derived from it or written alongside it.

**Replay.** How do you "resume" a function in the middle? You don't. You run it
again from the top. Each `Step` call has a position (command 0, 1, 2...). When
`Step` #0 is called and history already contains `StepCompleted` for command 0,
it returns the recorded value instantly *without calling the step function*.
The code fast-forwards through recorded steps until it reaches one with no
result, which executes for real. Replay costs a little CPU and requires the
code to be **deterministic**: given the same recorded results it must make the
same calls in the same order (no `time.Now()`, random numbers or I/O outside
steps). Step 2 detects code that breaks this rule.

**Suspension.** When a run must wait (timer not due, retry backoff), the
current task ends: `Step`/`Sleep` return `ErrSuspended`, the code returns it,
and the engine parks the run's task row with `run_at = wake time`. No worker
is occupied while waiting. When the time comes, any worker claims it and
replays.

**At-least-once execution of steps.** A step's result is saved *after* the step
runs. A crash between "the step did its side effect" and "the result is saved"
means the step will run again. This window cannot be closed in general — the
engine cannot atomically commit to Postgres *and* to Stripe. The standard
answer is an **idempotency key**: a value that is identical on every attempt
of the same logical step, which the external system uses to drop duplicates.
`StepInfo.IdempotencyKey()` returns `"<run id>/<command id>/<step name>"`.

## 2. Design

```
 eng.Start ──tx──► workflow_runs (status=running)
                   workflow_events #1 WorkflowStarted
                   jobs (key='run:<id>', pending)           ◄── one task row per run

 Worker: Claim task (Step 0 lease) ──► load history ──► call workflow fn
    Step k recorded?   yes ─► return saved output (no execution)
                       no  ─► execute ─► append StepCompleted (own tx) ─► continue
    Step k failed, retry due later ─► suspend(next_retry_at)
    Sleep not due      ─► append TimerStarted once ─► suspend(fire_at)
    fn returns value   ─► tx: append WorkflowCompleted + run.status + task done
    fn returns error   ─► tx: append WorkflowFailed + run.status + task done
    suspended          ─► tx: task.status=pending, run_at=wake time, attempts=0
    panic / DB error   ─► task fails ─► Step 0 retry with backoff (history untouched)
```

Event types (`internal/engine/events.go`): `WorkflowStarted`, `StepCompleted`,
`StepFailed` (one per failed attempt; `final: true` on the last),
`TimerStarted`, `TimerFired`, `WorkflowCompleted`, `WorkflowFailed`.

## 3. Files to read, in order

1. `internal/db/migrations/0002_workflows.sql` — `workflow_runs`,
   `workflow_events` (PK `(run_id, seq)`, `command_id`, `lease_token`), the
   append-only trigger, and `jobs.key`.
2. `internal/engine/events.go` — event types, payloads, the in-memory
   `history` index (`find`, `count` by command id).
3. `internal/engine/context.go` — the heart of it.
   - `Step`: replay a completed step → replay a final failure → wait for a
     pending retry → execute → record success, or record failure and suspend.
   - `Sleep`: record `fire_at` once, suspend until then.
   - `RetryPolicy.delay`, `StepInfo.IdempotencyKey`, `ErrSuspended`.
4. `internal/engine/store.go` — `CreateRun` (one transaction for run + first
   event + task), `appendEvent` (unique violation → `ErrHistoryConflict`),
   `FinishRun`, `Suspend`.
5. `internal/engine/engine.go` — `Worker.handleTask` / `executeTask`: how each
   outcome (suspended, completed, failed, panicked) is turned into database
   writes. `newClock` (database time).
6. `internal/queue/queue.go` — the additions: `EnqueueKeyed`, `RescheduleWith`,
   `CompleteWith` (transaction-friendly versions).
7. Tests: `internal/engine/engine_test.go`, `internal/engine/crash_unix_test.go`,
   and the helper `internal/testprocs/wfworker/main.go`.

## 4. Failure cases handled

| Failure | Outcome |
|---|---|
| Worker killed between steps | Lease expires; next worker replays recorded steps (not executed again) and continues |
| Worker killed after a step's side effect, before its result is saved | Step runs again (at-least-once); idempotency key dedupes the side effect |
| Worker killed after the last step, before completion is saved | Replay returns all 5 results from history; completion is written once |
| Step returns an error | `StepFailed` recorded; run sleeps until retry time; attempts counted from history |
| Step keeps failing | After `MaxAttempts`, `StepFailed{final}`; workflow receives `*StepError` |
| Non-retryable error | Fails immediately |
| Step panics | Treated as a failed attempt |
| Workflow code panics | Task retried with backoff; history unchanged |
| All workers stopped during a timer | Timer fire time is in history and in `jobs.run_at`; nothing is lost or reset |
| Two writers append the same event number | Primary key rejects one (`ErrHistoryConflict`); it abandons its task |
| Someone tries to edit history | Trigger raises "workflow_events is append-only" |
| Start called twice with the same id | Second call returns `ErrRunExists` |

## 5. How the tests prove the guarantees

Run: `./scripts/test-go.sh ./internal/engine/... -count=1 -v`

- **`TestFiveStepWorkflowKilledAtEveryBoundary` — done-when check.** One run,
  seven worker processes. Worker 1 pauses before step 1 and is SIGKILLed;
  worker 2 replays and pauses after step 1 and is killed; ... worker 6 pauses
  after step 5 (before completion) and is killed; worker 7 finishes. After
  every kill the test checks the step-execution counters to prove the kill
  really happened at that boundary (steps `1..k` ran once, the rest not at
  all). At the end: correct result `"go>1>2>3>4>5"`, every step executed exactly
  once, exactly 7 events in history.
- **`TestCrashAfterSideEffectBeforeSaveReRunsStep` — the at-least-once gap.**
  The same run is killed *inside* each step, after its side effect and before
  its result is saved. Each step's execution counter ends at 2 (the gap is
  real) while the `side_effects` table, keyed by `IdempotencyKey()`, has exactly
  one row per step (the gap is harmless when the side effect is idempotent).
- `TestStepRetriesAreDurable` — three attempts, history shows
  `StepFailed, StepFailed, StepCompleted`; between attempts the task row is
  `pending` (not held); the second backoff is ≥ 600 ms (doubling).
- `TestDurableTimerSurvivesWorkerRestart` — the only worker is stopped during
  a 1.5 s sleep; the task row is parked with `run_at == fire_at`; a new worker
  completes it after the fire time; steps before and after ran once each.
- `TestStepExhaustingRetriesFailsTheWorkflow`, `TestNonRetryableErrorFailsImmediately`,
  `TestStepPanicIsTreatedAsAFailedAttempt`, `TestWorkflowCodePanicRetriesTheTask`,
  `TestHistoryIsAppendOnly`, `TestStartWithExistingIDIsRejected`.

The two crash tests were run 5 times in a row (`-count=5`), the others 3 times,
all passing, before this step was committed.

## 6. Interview questions

**Q: Why replay instead of saving "current step = 3"?**
A step counter can't capture what the code did with step results (loops,
branches, local variables). Replay reconstructs all of it by re-running the
code with recorded results. The cost is the determinism requirement.

**Q: What does "deterministic" mean here, concretely?**
Given the same input and the same recorded step outputs, the workflow makes the
same sequence of `Step`/`Sleep` calls with the same names. Reading the clock,
generating random ids, or calling an API directly in workflow code breaks it;
do those inside a step so the value is recorded.

**Q: Can a step run twice? Can a step's result be recorded twice?**
Run twice: yes, if the worker crashes after the side effect but before saving.
Recorded twice: no. Event numbers are unique per run, and Step 2 adds fencing so
a stale worker can't append at all.

**Q: How would you make "charge the card" safe?**
Pass `info.IdempotencyKey()` as Stripe's `Idempotency-Key` header (or store it in
a unique column in your own DB). A retry with the same key returns the original
charge instead of making a new one.

**Q: Why commit each step separately instead of once per task?**
Batching loses all of a task's step results on a crash, so they'd all re-run.
Per-step commits bound re-execution to one step, at the cost of one transaction
per step.

**Q: Why are retries durable instead of a loop with sleep?**
A loop holds a worker slot and a lease for the whole backoff, and a crash
forgets the attempt count. Durable retries record each attempt and free the
worker during the wait.

**Q: How do durable timers work without a timer service?**
The fire time goes in history and the run's task row gets `run_at = fire_at`.
The queue's normal "claimable when due" rule wakes it. A week-long sleep costs
one row.

**Q: What happens with the history of a long-running loop?**
It grows with every iteration, and every task replays all of it — O(n) per
task, O(n²) overall. Real engines offer "continue-as-new" (start a fresh run
carrying the state). Not implemented here; listed in Known limits.

**Q: Why is a panic in workflow code a task failure, not a workflow failure?**
It's almost always a bug. Retrying the task with backoff means a fixed deploy
picks the run back up. Failing permanently would lose the run for a transient
reason.
