# Benchmark 20261127-085812 s6-after-partition

Workflow `bench` (3 trivial steps), 1m0s per rate (first 10s excluded), open-loop arrivals; latency = completion (DB clock) minus intended start time.

Environment: 12th Gen Intel(R) Core(TM) i7-1255U, 12 CPUs visible, 7965452 kB RAM, 4 workers x 32 concurrency. Commit c8bc0af.

| target/s | throughput/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | unfinished | rejected | sustained |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 100 | 100.0 | 18.1 | 27.1 | 34.7 | 43.8 | 50.3 | 0 | 0 | yes |
| 200 | 200.0 | 33.7 | 41.2 | 58.1 | 90.0 | 113.9 | 0 | 0 | yes |
| 300 | 300.0 | 43.0 | 60.8 | 92.0 | 121.5 | 152.5 | 0 | 0 | yes |
| 400 | 400.2 | 94.8 | 486.4 | 589.1 | 625.3 | 648.6 | 0 | 0 | yes |
| 600 | 396.0 | 17973.8 | 22238.4 | 23502.9 | 23556.1 | 23576.8 | 0 | 0 | no — throughput below 95% of target |
