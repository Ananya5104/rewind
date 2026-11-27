# Step 6 — Scale

**Goal:** partitioned event storage, multiple task queues, backpressure, and
archiving of old runs.

**Done when:** a load test shows what broke first, what was changed, and the
before and after numbers, all recorded here. ✅

---

## 1. Concepts

**Capacity vs. collapse.** Every system has a maximum throughput. A healthy
one, when offered more, *plateaus* at that maximum (and should refuse the
excess). An unhealthy one *collapses*: past some point, more offered load
means *less* work done, because the overload itself makes each unit of work
more expensive (contention, queues that make every operation slower, retries).
Step 4's baseline showed collapse: 200 workflows/s sustained, but 300/s
offered produced 104/s completed, and 600/s produced 8/s.

**Find the bottleneck, don't guess it.** Under load, look at where time is
spent. For Postgres, `pg_stat_activity` shows what each session is waiting on
(`wait_event_type`/`wait_event`); `docker stats` shows which component burns
CPU; `EXPLAIN (ANALYZE, BUFFERS)` shows what a query really does.
`scripts/diagnose.sh <rate>` does the first two every 2 s during a load run.

**Little's law and backpressure.** Queueing delay ≈ backlog ÷ throughput. If
work arrives faster than it can be done, the backlog — and so the latency of
*every* new request — grows without bound. The only fixes are more capacity
or admitting less work. Backpressure is the second: refuse work at the front
door (with a clear "retry later") so that the work you accept finishes in
bounded time. Refusing early is cheap; abandoning work halfway is not.

**Partitioning.** Splitting one big table into several physical tables by a
key. Postgres routes each row to its partition and, for queries that filter
on the key, touches only that partition. It bounds index and vacuum size per
partition. It does not, by itself, make a single server faster.

**Archiving.** Moving finished data out of the tables that live traffic
touches, so their size tracks *live* work instead of *all* work ever done.

## 2. What broke first, what was changed, before/after

All numbers: `scripts/bench.sh`, workflow `bench` (3 trivial steps: one poll,
three recorded events and one completion per run), 60 s per rate, first 10 s
excluded, open-loop arrivals, latency from the *intended* start time to the
database's completion time. 4 TypeScript workers × 32 concurrent tasks, one
server, one Postgres (fsync on). Machine: Intel i7-1255U laptop, 12 logical
CPUs, 8 GB for Docker Desktop (WSL2) — everything on one laptop. Each run on
an otherwise idle machine; result files in `bench/results/`.

### Before (commit c8bc0af) — `bench-20261127-083001-s6-before.md`

| offered/s | completed/s | p50 | p99 | unfinished |
|---:|---:|---:|---:|---:|
| 100 | 99.7 | 176 ms | 462 ms | 0 |
| 200 | 199.9 | 458 ms | 824 ms | 0 |
| 300 | **103.9** | 37.8 s | 38.8 s | 0 |
| 400 | **47.6** | 71.0 s | 72.8 s | 0 |
| 600 | **8.1** | 106 s | 124 s | 18 528 |

### Bottleneck 1: NOTIFY serialised every start

`scripts/diagnose.sh 300` (`bench/diagnose-300-20261127-133639.txt`):

```
20 | Lock   | object   | active | commit      ← 20 of 32 server connections
 5 | LWLock | WALWrite | active | commit
```

`Lock: object` in `COMMIT` is the database-wide lock Postgres takes to commit
a transaction that called `pg_notify`, held through its WAL flush. Step 3's
trigger notified on every new job, so every workflow start committed one at a
time with its own fsync (no group commit). Starts piled up holding pool
connections; worker RPCs that *finish* runs could not get connections;
completions fell — collapse.

**Change 1** (migration 0006, `internal/server/notifier.go`): drop the
trigger. The server wakes exactly one of its own waiting polls per new task
(in-process), and sends at most one coalesced NOTIFY per queue per 50 ms for
other replicas, from its own tiny transaction.

`bench-20261127-083719-s6-after-notify.md` (backpressure off):

| offered/s | completed/s | p50 | p99 |
|---:|---:|---:|---:|
| 100 | 100.0 | 20 ms | 37 ms |
| 200 | 200.0 | 36 ms | 76 ms |
| 300 | 300.3 | 55 ms | 223 ms |
| 400 | 345.4 | 4.7 s | 7.9 s |
| 600 | 212.5 | 59.2 s | 77.8 s |

Sustained capacity 200/s → 300/s, p99 at 200/s 824 → 76 ms. But past ~350/s
throughput still degraded (600 offered → 212 completed).

### Bottleneck 2: every claim scanned the whole backlog

`scripts/diagnose.sh 600` (`bench/diagnose-600-20261127-140736.txt`):
Postgres at 530–670% CPU; the claim query the hottest statement. `EXPLAIN
ANALYZE` of the claim with 20 000 pending tasks:

```
Bitmap Heap Scan on jobs (rows=20000)  ←  reads the entire backlog
  BitmapOr: jobs_pending_idx (20000 rows) + jobs_running_idx
Sort (quicksort 1862kB) → Limit 1      Execution Time: 6.452 ms, 369 buffers
```

The `(pending AND due) OR (running AND expired)` condition defeated the
ordered index: each claim cost O(backlog). The further behind, the slower
each claim — a feedback loop.

**Change 2** (`internal/queue/queue.go`, `Claim`): two ordered `LIMIT` scans
(expired leases, then due pending tasks). Same backlog: `Index Scan using
jobs_pending_idx … Execution Time: 0.055 ms, 5 buffers` — 117× less, and
independent of backlog size.

`bench-20261127-084739-s6-after-claim.md` (backpressure off):

| offered/s | completed/s | p50 | p99 |
|---:|---:|---:|---:|
| 300 | 300.0 | 41 ms | 88 ms |
| 400 | 399.5 | 65 ms | 290 ms |
| 600 | **409.9** | 15.8 s | 21.2 s |

Capacity ~410/s, and overload now **plateaus** instead of collapsing. Latency
at 600/s is still unbounded, because the backlog grows for as long as the
overload lasts.

### Change 3: backpressure

`internal/server/admission.go`: refuse a start with `RESOURCE_EXHAUSTED`
(HTTP 429) when the queue's runnable backlog is ≥ 1000, or when 8 start
transactions are already in flight and no slot frees within 100 ms. Per queue;
limits configurable (`REWIND_MAX_BACKLOG`, `REWIND_MAX_CONCURRENT_STARTS`).

`bench-20261127-085113-s6-after-backpressure.md`:

| offered/s | completed/s | p99 (accepted) | rejected |
|---:|---:|---:|---:|
| 400 | 398.3 | 271 ms | 414 (1.7%) |
| 600 | 421.4 | 278 ms | 10 376 |
| 800 | 402.7 | 318 ms | 23 430 |

At 2× capacity, accepted work still completes with p99 ≈ 0.3 s (vs 21 s
without backpressure). Cost: right at capacity (400/s) about 1.7% of starts
are refused — the concurrent-start cap trips on bursts. A client must treat
`RESOURCE_EXHAUSTED` as "retry later".

### Change 4: partitioned event storage — measured, no gain on one node

Migration 0007: `workflow_events` partitioned by `HASH(run_id)`, 8
partitions. Same test at 400/s, three 60 s runs each
(`bench-20261127-090145-s6-partition-repeat400.md`, `bench-20261127-090534-s6-nopartition-repeat400.md`):

| | p99 at 400/s (3 runs) | completed/s |
|---|---|---:|
| unpartitioned | 483, 399, 410 ms | ~400 |
| partitioned | 648, 642, 668 ms | ~400 |

Partitioning made tail latency near capacity **worse by ~200 ms**, with no
throughput change. It stays (it was a stated requirement, and it bounds
per-partition index/vacuum size as history grows), and the cost is recorded in
Known limits. I did not establish the cause; partition routing and the
per-insert foreign-key check are the first suspects.

### Change 5: archiving — `scripts/archive-check.sh` (`bench/archive-check.txt`)

After ~17 800 runs at 300/s: hot tables `workflow_runs` 6.3 MB, events
18 MB, `jobs` 5.4 MB, 17 813 rows each in runs/jobs and 89 065 events.
`rewind archive --older-than 0s` moved all 17 813 runs in 2.6 s (wall clock,
including `docker exec`); hot tables then had 0 rows (space reused after
VACUUM), the archive tables held the data, and `rewind show` still displayed
an archived run. Archiving does not change throughput at this scale; it keeps
hot-table size proportional to live work.

### After (all changes, default settings) — `bench-20261127-091744-s6-after-all.md`

| offered/s | completed/s | p50 | p99 | rejected | before: completed/s, p99 |
|---:|---:|---:|---:|---:|---|
| 100 | 100.0 | 23 ms | 39 ms | 0 | 99.7, 462 ms |
| 200 | 200.0 | 34 ms | 58 ms | 0 | 199.9, 824 ms |
| 300 | 300.0 | 44 ms | 85 ms | 0 | **103.9, 38.8 s** |
| 400 | 391.3 | 95 ms | 280 ms | 453 | **47.6, 72.8 s** |
| 600 | 402.3 | 221 ms | 320 ms | 11 557 | **8.1, 18 528 unfinished** |
| 800 | 394.7 | 224 ms | 330 ms | 24 040 | — |

What limits it now: at ~400/s Postgres is the busiest component (WAL flushes
and per-event commits); each workflow costs ~6 commits. Next steps would be
batching a task's events into fewer commits (trading the one-step
re-execution window), fewer RPCs per task, or more hardware.

## 3. Files to read, in order

1. `scripts/diagnose.sh` — how the bottlenecks were found.
2. `internal/db/migrations/0006_no_notify_trigger.sql`, then
   `internal/server/notifier.go` (targeted in-process wake-ups, coalesced
   cross-server NOTIFY), then the `PollTask` loop in `internal/server/server.go`.
3. `internal/queue/queue.go` — `Claim` (two ordered scans; read the comment).
4. `internal/server/admission.go` and where `Admit` is called
   (`StartWorkflow`, `ForkRun`, HTTP start/fork).
5. `internal/db/migrations/0007_partition_events.sql` (rebuild as a
   partitioned table; append-only trigger with the archiving exception).
6. `internal/db/migrations/0008_archive.sql`, `internal/engine/archive.go`
   (the data-modifying CTE), the archive fallback in `GetRun`/`History`,
   `rewind archive`, `REWIND_ARCHIVE_AFTER` in `cmd/rewind-server/main.go`.
7. Tests: `internal/server/admission_test.go`, the notifier tests in
   `internal/server/server_test.go`, `internal/engine/archive_test.go`.

## 4. Failure cases handled

| Case | Behaviour |
|---|---|
| Offered load above capacity | Excess starts refused (`RESOURCE_EXHAUSTED`/429); accepted work keeps bounded latency |
| One queue flooded | Only that queue's starts are refused; other queues unaffected |
| Backlog snapshot stale (≤250 ms) | Limit can be overshot by a quarter second of arrivals |
| Many idle pollers, one new task | Exactly one poll is woken (no thundering herd) |
| Woken poll finds work some other way | Passes the wake-up on to another waiting poll |
| Second server replica | Learns of new work by coalesced NOTIFY (≤50 ms) or the 500 ms fallback |
| Timer comes due (no API call) | Found by the fallback re-check (≤500 ms) |
| Archiving while workers run | Only finished runs move; `SKIP LOCKED` lets replicas share batches |
| Fork of an archived run | Works: reads fall back to the archive |
| Deleting history outside archiving | Still rejected by the trigger |

## 5. How the tests prove the guarantees

- `TestStartsAreRefusedWhenTheQueueBacklogIsFull`: limit 3; the 4th start on
  queue `a` gets `RESOURCE_EXHAUSTED`, queue `b` is unaffected, and after
  draining `a`, starts are accepted again.
- `TestTaskQueuesAreIsolated`: a `cpu` poll never receives a `gpu` task.
- `TestPollIsWokenWhenARunStarts` (fallback 30 s; woken in < 2 s),
  `TestPollOnAnotherServerIsWokenByNotify` (two replicas on one database;
  replica B woken via NOTIFY, asserted by its receive counter),
  `TestPublishWakesOnePollPerTask` (2 tasks wake exactly 2 of 5 waiters).
- `TestArchiveMovesFinishedRunsAndKeepsThemReadable`: batches 2+2+1+0, running
  run and its pending signal untouched, hot tables emptied, archived run and
  history readable, fork of an archived run completes, deletes outside
  archiving still rejected.
- All earlier suites pass on the partitioned table (append-only trigger,
  crash tests, SIGSTOP fencing, e2e). Queue suite re-run 3× after the claim
  change. A 15-minute chaos run on this code passed (README / Step 7).
- Performance claims: the result files listed above, reproducible with
  `scripts/bench.sh` (flags in each file's header), `scripts/diagnose.sh`,
  `scripts/archive-check.sh`.

## 6. Interview questions

**Q: Your throughput went *down* when load went up. Why does that happen?**
Contention that grows with load. Here, a lock serialising commits (NOTIFY) and
a per-claim cost proportional to the backlog. Each made the system slower
exactly when it was behind, a positive feedback loop.

**Q: How did you find the NOTIFY problem?**
Sampled `pg_stat_activity` during the overload: most server connections were
in `COMMIT` waiting on `Lock: object`. That wait at commit is characteristic
of `NOTIFY`: Postgres takes a global lock to queue notifications at commit.

**Q: Isn't dropping the trigger risky — what if someone inserts a job without the server?**
Every runnable task is still found by the poller's fallback re-check (≤500 ms).
Wake-ups are a latency optimisation, never a correctness requirement — that
was a design rule from Step 3, which is what made this change safe.

**Q: Why did `OR` hurt so much?**
The planner can't use one ordered index scan for an `OR` across two partial
indexes; it builds a bitmap of all matching rows and sorts them. With
`LIMIT 1` you want an index scan that stops at the first unlocked row. Two
queries give the planner two ordered scans.

**Q: Why reject at the front door instead of letting the queue absorb bursts?**
Bursts are absorbed up to the backlog limit. Beyond it, accepting more only
raises everyone's latency (Little's law). Refusing early lets clients retry
elsewhere or later; accepted work keeps its latency.

**Q: Partitioning made things slower. Why keep it?**
It was required, and it bounds per-partition index and vacuum work as history
grows. On one node with this workload it costs ~200 ms of p99 near capacity;
that is documented, and the first experiments I'd run are fewer partitions
and different plan caching.

**Q: What's the next bottleneck?**
Commits: ~6 per workflow, each a WAL flush (group commit helps). Batching a
task's events into one commit would cut that, at the cost of widening the
at-least-once window from one step to one task.

**Q: How would you scale beyond one Postgres?**
Shard by run id (the claim and history are per run, so runs are independent),
one queue table per shard, a router in the server. The fencing and replay
model don't change.
