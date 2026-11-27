# Chaos run 20261127-130001 — PASS

- chaos duration: 15m0s, load: 4.0 workflows/s, seed: 1795764601200751900
- faults injected: 178 (kill-postgres 26, kill-server 54, kill-worker 62, pause-worker 36)
- all runs finished 2s after the chaos period ended

| check | result |
|---|---|
| runs started / completed with the expected result | 3600 / 3600 |
| lost or unfinished runs | 0 |
| wrong results | 0 |
| history violations (36000 events checked) | 0 |
| finished steps re-run (18000 steps, 18110 executions) | 0 |
| signal violations | 0 |
| dead-lettered tasks | 0 |
| re-executions in the at-least-once window (allowed) | 110 |
