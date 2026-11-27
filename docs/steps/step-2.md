# Step 2 — Correctness under failure

**Goal:** heartbeats, fencing tokens, detection of workflow code that no
longer matches its history, signals (waiting for outside events), and
cancellation.

**Done when:** a worker frozen with SIGSTOP and resumed after losing its lease
has its stale write rejected, and changing a workflow's steps mid-run gives a
clear error instead of corrupting data. ✅

---

## 1. Concepts

**The zombie worker problem.** Leases (Step 0) assume a worker that stops
renewing is dead. But a worker can be *paused* — a long GC pause, a VM being
live-migrated, a laptop lid closed, `kill -STOP`. When it resumes it has no
idea time passed; it carries on and writes its result. Meanwhile its lease
expired and another worker took over. Now two workers believe they own the run.

**Fencing tokens** (the term comes from Martin Kleppmann's writing on
distributed locks). Each lease grant gets a number larger than every previous
one. Every write carries the writer's token, and the storage *checks* it:
"reject unless your token is the current one." The zombie's token is old, so
its write is refused no matter what the zombie believes. The crucial part is
that the check and the write happen atomically in the storage system — here,
in one Postgres transaction that locks the task row.

**Heartbeats.** If leases are short (fast failover) but steps are long (an LLM
call can take a minute), a healthy worker would lose its lease mid-step. A
heartbeat renews the lease periodically. It also gives the worker an early
warning: if renewal fails because the lease is gone, stop working.

**Determinism and code changes.** Replay (Step 1) matches recorded results to
code by position. If you deploy new code that renamed step 2, a run that
recorded the old step 2 would feed the *old* step's result into the *new*
step. That is silent data corruption. The engine must detect the mismatch and
stop.

**Signals.** Workflows often wait for the outside world: a human approval, a
webhook, a payment confirmation. A signal is a named message sent to a run.
The workflow calls `WaitSignal("approve")`; if the signal isn't there, the run
parks (no worker held) until it arrives.

**Cancellation.** Asking a run to stop, cleanly: the currently running step's
context is cancelled, and the run ends in a recorded `cancelled` state rather
than being killed halfway through.

## 2. Design

```
Worker task for run R (lease token T)
 ├── heartbeat goroutine, every Lease/3:
 │     UPDATE jobs SET lease_expires_at = now()+lease WHERE id=… AND lease_token=T
 │       0 rows  → cancel task context (cause: lease lost)
 │     SELECT cancel_requested → if true: cancel task context (cause: cancelled)
 │
 └── workflow code
       Step/Sleep/WaitSignal → begin(kind, name)
           sticky fatal error?  → return it
           cancel requested?    → ErrCancelled
           history at this position has a different kind/name → NondeterminismError (sticky, no writes)
       every write → one transaction:
           SELECT … FROM jobs WHERE id=… AND lease_token=T FOR NO KEY UPDATE   ← fencing
           INSERT INTO workflow_events …                                      ← append
```

**Signals:**

```
Signal(R, "approve", v):  tx { check run is running; INSERT workflow_signals; WakeKeyed('run:R') }
WakeKeyed:  pending task → run_at = now()      running task → wake = true
Reschedule: run_at = CASE WHEN wake THEN now() ELSE planned END
WaitSignal: history has SignalReceived for this position? → return it
            else fenced tx { oldest unconsumed signal of that name; append SignalReceived; mark consumed }
            none → suspend until "never" (woken by the next Signal)
```

## 3. Files to read, in order

1. `internal/db/migrations/0003_signals_cancel.sql` — `jobs.wake`,
   `cancel_requested`, `workflow_signals`.
2. `internal/queue/queue.go` — `LockLease` (the fencing check),
   `ExtendLease` (heartbeat), `WakeKeyed`, and the `wake` handling in
   `RescheduleWith` and `Claim`.
3. `internal/engine/store.go` — `appendEvent` (calls `LockLease` first),
   `writeCtx`/`inTx` (writes don't depend on local cancellation — see bug B-3),
   `SendSignal`, `RequestCancel`, `consumeSignal`, `heartbeat`.
4. `internal/engine/context.go` — `begin` (the single gate every command
   passes through), `checkFinished`, `NondeterminismError`, `WaitSignal`,
   and how `Step` treats an interrupted attempt.
5. `internal/engine/engine.go` — `executeTask` (the heartbeat goroutine and the
   order outcomes are checked in: nondeterminism, then cancel, then suspend),
   `heartbeat`, `finishCancelled`.
6. Tests: `internal/engine/correctness_test.go`, then
   `TestFrozenWorkerStaleWriteIsRejected` in `internal/engine/crash_unix_test.go`.

## 4. Failure cases handled

| Failure | What happens |
|---|---|
| Worker frozen (SIGSTOP/GC/VM pause) past its lease, then resumes | Its next write fails the fencing check (`ErrLeaseLost`); it abandons the task. Its heartbeat also notices and cancels its step context |
| …and the new owner hasn't written anything yet | Still rejected: fencing does not depend on the new owner having written (unlike the `(run_id, seq)` key) |
| Healthy step longer than the lease | Heartbeats renew the lease; nobody takes over |
| Worker believes it lost the lease (heartbeat error) | Writes still go to the database, which decides — no split-brain from local belief |
| Step renamed / replaced / inserted / removed mid-run | `NondeterminismError` naming the position; run stays `running` with the error visible; history untouched; rollback resumes the run |
| Workflow code swallows the nondeterminism error and keeps going | Error is sticky; later steps neither execute nor write |
| Signal sent before the workflow waits | Buffered in the inbox; delivered in send order |
| Signal arrives while the task is executing | Wake flag: the task's reschedule becomes "now" |
| Signal to a finished / unknown run | `ErrRunFinished` / `ErrRunNotFound` |
| Cancel while waiting (timer/signal) | Run woken, ends `cancelled` with reason |
| Cancel during a long step | Heartbeat cancels the step context; attempt not recorded as a failure; run ends `cancelled` |

## 5. How the tests prove the guarantees

Run: `./scripts/test-go.sh ./internal/engine/... -count=1 -v`

- **`TestFrozenWorkerStaleWriteIsRejected` — done-when check.** Worker A
  (lease 1 s) enters step 3 and is frozen with SIGSTOP. Worker B takes over
  after the lease expires, replays steps 1–2, and is held *inside* step 3
  for 5 s (so it hasn't written event #4). A is resumed with SIGCONT; its step
  finishes and it tries to write event #4. The test waits for A's log line
  `lost ownership of run … lease lost`, then checks that history still has
  exactly 3 events at that moment — proving it was the fencing check, not the
  primary key, that rejected A. Finally B completes the run, result is
  correct, and every event after #3 carries B's token.
- `TestFencingRejectsAppendWithStaleLease` — the same rule as a unit test at
  the store level.
- **`TestChangedWorkflowCodeIsDetectedWithoutCorruptingHistory` — done-when
  check**, five variants: renamed step, step replaced by a sleep, step
  inserted, steps removed, and a mismatch whose error the workflow code
  ignores. For each: v1 runs two steps and parks on a signal; v2 is deployed
  and the run is woken. The test checks the error text (position, recorded
  call, new call), status still `running`, history byte-for-byte identical,
  no new step body executed. Then v1 is redeployed and the run completes with
  each step executed exactly once.
- `TestHeartbeatKeepsLeaseDuringLongStep` — a 2.4 s step with a 600 ms lease
  and two competing workers: step runs once, one token throughout.
- Signals: `TestSignalWakesWaitingWorkflow`,
  `TestSignalsSentEarlyAreBufferedAndDeliveredInOrder`,
  `TestSignalToFinishedOrUnknownRun`, `TestWakeWhileRunningReschedulesImmediately`
  (the wake-flag race, tested at queue level where the timing is controllable).
- Cancellation: `TestCancelWaitingRun`, `TestCancelInterruptsRunningStep`.

The SIGSTOP and SIGKILL tests ran 5 times in a row and the whole suite 3
times in a row with no failures before this step was committed.

## 6. Interview questions

**Q: Why isn't a lease enough on its own?**
A lease tells the *holder* when to stop, but the holder may not be running
when that time comes (paused process). Only the storage can enforce it, by
rejecting writes from expired holders: that's the fencing token.

**Q: How exactly is the check atomic with the write?**
In one transaction: `SELECT … FROM jobs WHERE id=$1 AND lease_token=$2 FOR NO KEY UPDATE`,
then the `INSERT`. The row lock means a concurrent claim can't change the
token until we commit (`Claim` uses SKIP LOCKED, so it skips the row for now).
If the claim committed first, our `SELECT` sees the new token and returns
nothing.

**Q: The run's history already has a primary key on (run_id, seq). Why do you
need fencing as well?**
The key only rejects the *second* writer of a given seq. If the zombie writes
first, the legitimate owner is the one rejected and the zombie's result
stands. My SIGSTOP test builds exactly that race.

**Q: What happens to a zombie's external side effects?**
Fencing protects the history, not the outside world: the zombie may already
have called the payment API. That's why steps should pass an idempotency key
(and, where the downstream supports it, the fencing token itself).

**Q: How do you detect non-deterministic workflow code?**
Each command position records its kind and name. On replay, if the code calls
something different at a recorded position, or finishes while history has
more commands, that's a mismatch. Limitation: same name, different behaviour
goes unnoticed, because step inputs aren't recorded.

**Q: Why not fail the run on a mismatch?**
It's usually a deploy mistake. Failing permanently loses work. Keeping the run
blocked with a clear error and retrying the task means rolling back the deploy
fixes it. The proper way to evolve in-flight workflows is a versioning API
(not implemented — Known limits).

**Q: How do signals avoid races with the worker?**
The sender never touches history. It writes to an inbox and wakes the run.
Only the lease holder moves a signal into history, in the same fenced
transaction that marks it consumed. The wake flag covers a signal arriving
mid-task.

**Q: How does cancellation reach a step that's blocked in an HTTP call?**
The heartbeat goroutine reads `cancel_requested` and cancels the step's
`context.Context`; an HTTP client using that context aborts. A step that
ignores its context runs to the end, but the run still ends `cancelled` and
the result isn't recorded.

**Q: Heartbeat interval vs lease length?**
Lease/3: tolerates a missed heartbeat or two. Short leases mean fast failover
but more heartbeat writes and more risk of false expiry under load; long
leases mean slow recovery after a real crash.
