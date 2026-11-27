# Benchmark 20261127-083719 s6-after-notify

Workflow `bench` (3 trivial steps), 1m0s per rate (first 10s excluded), open-loop arrivals; latency = completion (DB clock) minus intended start time.

Environment: 12th Gen Intel(R) Core(TM) i7-1255U, 12 CPUs visible, 7965452 kB RAM, 4 workers x 32 concurrency. Commit c8bc0af.

| target/s | throughput/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | unfinished | rejected | sustained |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 100 | 100.0 | 19.6 | 27.9 | 36.5 | 48.2 | 50.1 | 0 | 0 | yes |
| 200 | 200.0 | 35.9 | 47.6 | 76.4 | 99.8 | 114.7 | 0 | 0 | yes |
| 300 | 300.3 | 55.0 | 99.5 | 223.4 | 253.8 | 267.3 | 0 | 0 | yes |
| 400 | 345.4 | 4663.6 | 7810.0 | 7894.1 | 7932.7 | 7953.1 | 0 | 0 | no — throughput below 95% of target |
| 600 | 212.5 | 59197.7 | 76476.4 | 77821.4 | 77847.3 | 77868.0 | 0 | 0 | no — throughput below 95% of target |
