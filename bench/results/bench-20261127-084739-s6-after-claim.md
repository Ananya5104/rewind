# Benchmark 20261127-084739 s6-after-claim

Workflow `bench` (3 trivial steps), 1m0s per rate (first 10s excluded), open-loop arrivals; latency = completion (DB clock) minus intended start time.

Environment: 12th Gen Intel(R) Core(TM) i7-1255U, 12 CPUs visible, 7965452 kB RAM, 4 workers x 32 concurrency. Commit c8bc0af.

| target/s | throughput/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | unfinished | rejected | sustained |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 100 | 100.0 | 18.0 | 25.4 | 32.6 | 47.0 | 65.0 | 0 | 0 | yes |
| 200 | 200.1 | 33.3 | 50.7 | 70.0 | 88.9 | 103.8 | 0 | 0 | yes |
| 300 | 300.0 | 40.7 | 53.8 | 87.5 | 157.3 | 177.1 | 0 | 0 | yes |
| 400 | 399.5 | 65.3 | 189.3 | 289.9 | 362.2 | 393.0 | 0 | 0 | yes |
| 600 | 409.9 | 15832.0 | 20181.3 | 21229.3 | 21279.6 | 21297.7 | 0 | 0 | no — throughput below 95% of target |
