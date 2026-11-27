# Benchmark 20261127-090534 s6-nopartition-repeat400

Workflow `bench` (3 trivial steps), 1m0s per rate (first 10s excluded), open-loop arrivals; latency = completion (DB clock) minus intended start time.

Environment: 12th Gen Intel(R) Core(TM) i7-1255U, 12 CPUs visible, 7965452 kB RAM, 4 workers x 32 concurrency. Commit c8bc0af.

| target/s | throughput/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | unfinished | rejected | sustained |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|
| 400 | 402.6 | 76.6 | 270.5 | 483.3 | 518.2 | 559.8 | 0 | 0 | yes |
| 400 | 400.1 | 93.2 | 288.8 | 399.2 | 506.8 | 563.3 | 0 | 0 | yes |
| 400 | 399.9 | 94.5 | 263.8 | 409.6 | 496.7 | 529.3 | 0 | 0 | yes |
