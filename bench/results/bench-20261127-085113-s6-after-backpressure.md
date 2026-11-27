# Benchmark 20261127-085113 s6-after-backpressure

Workflow `bench` (3 trivial steps), 1m0s per rate (first 10s excluded), open-loop arrivals; latency = completion (DB clock) minus intended start time.

Environment: 12th Gen Intel(R) Core(TM) i7-1255U, 12 CPUs visible, 7965452 kB RAM, 4 workers x 32 concurrency. Commit c8bc0af.

| target/s | throughput/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | unfinished | rejected | sustained |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 400 | 398.3 | 74.1 | 205.2 | 270.5 | 311.7 | 349.3 | 0 | 414 | no — 414 starts rejected by backpressure |
| 600 | 421.4 | 216.9 | 247.4 | 278.0 | 304.0 | 345.0 | 0 | 10376 | no — 10376 starts rejected by backpressure; throughput below 95% of target |
| 800 | 402.7 | 222.2 | 254.6 | 318.0 | 426.7 | 449.3 | 0 | 23430 | no — 23430 starts rejected by backpressure; throughput below 95% of target |
