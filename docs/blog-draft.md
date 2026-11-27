# Draft: Five bugs that taught me what "durable" actually means

*Draft blog post. Everything below happened while building Rewind, a durable
execution engine on Postgres; each bug has an entry in DECISIONS.md with the
test that now guards it.*

---

I built a small Temporal-style engine: workflows are ordinary code, each step's
result is appended to a history in Postgres, and after a crash the code is
replayed from the top with recorded results returned instead of re-executed.
The core idea fits on a slide. The bugs did not. Here are the five that taught
me the most — three of which passed every test I had written at the time.

## 1. The signal that was delivered and lost at the same time

**Found by:** a 15-minute chaos run. 3,600 workflows, 166 random faults
(SIGKILL workers, the server, and Postgres itself). 3,599 completed. One sat in
`running` forever.

My checker had a ledger: every step function POSTs `(run, step, lease token)`
to the harness before returning. For the stuck run the ledger said: steps 1
and 2 ran, then nothing. Step 3 comes after `waitForSignal("go")`, and the
harness had definitely sent that signal. The fault log showed Postgres being
SIGKILLed and then the server being SIGKILLed within four seconds, right when
the run was waiting for its signal.

Signals go into an inbox. When workflow code waits, the worker calls
`ConsumeSignal`, and the server, in one transaction, appends `SignalReceived`
to history and marks the inbox row consumed. That transaction committed. The
reply never reached the worker, because the server died. The SDK did the
sensible thing — retried — and the server did the literal thing: "oldest
unconsumed signal named go?" None. Not found. The worker parked the run until
the next signal. Which would never come, because the signal it was waiting for
was already in its history, one event past where the worker thought it was.

I had solved exactly this problem one step earlier for `RecordEvent`: if the
event at that sequence number exists *with the caller's lease token*, it must
be the caller's own earlier write, so return success. Lease tokens are unique
per claim, so the check is exact. I simply hadn't applied it to the other
write RPC. The fix took ten lines. Reproducing it deterministically — call
`ConsumeSignal` twice with the same request — took one test, which failed
before the fix.

**Lesson:** every RPC that writes needs an answer to "what if this committed
and the reply was lost?" Make that a checklist item, not something you
remember per endpoint.

## 2. The test that passed for the wrong reason (twice)

The scenario I cared about most: worker A is frozen (SIGSTOP) mid-step, its
lease expires, worker B takes over, A wakes up and tries to save its result.
A must be rejected. My test did exactly this and passed.

Then I looked at *why* A was rejected. A's heartbeat goroutine had woken up
first, noticed the lease was gone, and cancelled the task's context; A's write
then died with `context canceled` before reaching the database. Safe — by
accident. The fencing check (`SELECT … WHERE lease_token = $mine FOR NO KEY
UPDATE` in the same transaction as the insert) never ran. And the same flaw
meant a *legitimate* write — recording a cancellation — could die the same way.

The cause was one variable: my transaction helper derived a detached context,
then passed the *caller's* context into the callback. I fixed it, and changed
the test to assert the rejection reason was `lease lost` and that history had
exactly three events at that moment — proving the primary key on
`(run_id, seq)` could not have been what stopped A.

The second time was the long-poll wake-up test. It passed. The LISTEN
connection had in fact never connected: it was given a pool URL containing
`pool_max_conns`, which a plain `pgx.Connect` forwards to Postgres as an
unknown setting. My notifier, on every failed reconnect, woke all pollers "in
case we missed something" — so the test's poll woke up within a second anyway.
The test now asserts that a notification was actually received.

**Lesson:** a passing safety test is not evidence until you've checked which
code path made it pass. Assert the *mechanism*, not just the outcome.

## 3. NOTIFY: when more load gets less done

The first benchmark: 200 workflows/s sustained, p99 under a second. 300/s
offered: 104/s completed, and 38-second latencies. 600/s: 8 per second.
Throughput didn't plateau; it collapsed.

Sampling `pg_stat_activity` every two seconds during the overload showed 20
of the server's 32 connections in `COMMIT`, waiting on `Lock: object`. That is
the lock Postgres takes, database-wide, to commit any transaction that called
`pg_notify` — and it's held through the WAL flush. I had a trigger that
notified on every new task so long-polling workers would wake instantly. So
every workflow start committed single file, one fsync each, no group commit.
Starts piled up holding pool connections; the worker RPCs that *finish*
workflows couldn't get connections; completions fell; the backlog grew.

The fix was to stop notifying from inside the hot transaction: the server
wakes its own pollers in-process (exactly one per new task, so no thundering
herd), and sends at most one coalesced NOTIFY per queue every 50 ms for other
replicas. 300/s went from 104 completed/s and p99 38.8 s to 300/s and p99
85 ms. What made the change safe was a rule from much earlier: wake-ups are a
latency optimisation, never needed for correctness — pollers always re-check
on a timer.

## 4. `OR` and the cost of a claim

With NOTIFY fixed, the system sustained ~345/s, but beyond that it still
degraded. Postgres was at six cores. `EXPLAIN ANALYZE` on the claim query
with a 20,000-task backlog:

```
WHERE (status='pending' AND run_at <= now()) OR (status='running' AND lease_expires_at <= now())
ORDER BY run_at LIMIT 1 FOR UPDATE SKIP LOCKED
→ BitmapOr over both partial indexes, 20,000 rows, quicksort, 6.4 ms
```

To hand out *one* task, every claim read and sorted the entire backlog. So the
further behind the system fell, the more each claim cost. Splitting it into
two queries — expired leases first, then due pending tasks — gives two ordered
index scans that stop at the first unlocked row: 0.055 ms at the same backlog.
Overload now plateaus at ~410/s instead of falling off a cliff, and with
admission control (refuse starts when a queue's backlog is full), accepted work
at 2× capacity keeps a p99 around 0.3 s.

**Lesson:** look at the plan under the *worst* data, not the test data. An
empty queue makes every claim query look perfect.

## 5. The measurement that lied (my fault)

Two of my "before" benchmarks were garbage. The first ran while I was
running the test suite on the same laptop. For the second I'd stopped a
background benchmark — the shell died, but its load-generator *container* kept
going, and the next run shared its compose project: two load generators, one
stack. I only noticed because the numbers were impossible.

Both result sets are deleted, every published number comes from a run on an
idle machine, the "before" was rebuilt from a clean clone of the old commit,
and the README says plainly that these are single-laptop numbers.

**Lesson:** the benchmark harness is code too, and the environment is part of
the measurement. Record the commit and machine in every results file.

---

## What I'd tell myself at the start

- Fencing tokens are the whole game for correctness under pauses; leases
  alone only tell the *holder* when to stop.
- For every write: what happens if it commits and the reply is lost?
- Build the checker before the chaos — and test that the checker fails when it
  should.
- Measure, change one thing, measure again. Write down the numbers you didn't
  like, too (partitioning made my p99 worse on one node; it's in the README).
