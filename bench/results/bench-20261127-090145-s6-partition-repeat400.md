# Benchmark 20261127-090145 s6-partition-repeat400

Workflow `bench` (3 trivial steps), 1m0s per rate (first 10s excluded), open-loop arrivals; latency = completion (DB clock) minus intended start time.

Environment: 12th Gen Intel(R) Core(TM) i7-1255U, 12 CPUs visible, 7965452 kB RAM, 4 workers x 32 concurrency. Commit c8bc0af.

| target/s | throughput/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | unfinished | rejected | sustained |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 400 | 403.6 | 86.1 | 385.6 | 648.4 | 679.3 | 695.6 | 0 | 0 | yes |
| 400 | 395.0 | 116.5 | 369.2 | 641.6 | 690.1 | 723.0 | 0 | 0 | yes |
| 400 | 400.1 | 116.1 | 417.6 | 667.8 | 742.0 | 780.9 | 0 | 0 | yes |
