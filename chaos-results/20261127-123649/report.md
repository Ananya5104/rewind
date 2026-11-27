# Chaos run 20261127-123649 — FAIL

- chaos duration: 15m0s, load: 4.0 workflows/s, seed: 1795763209260145200
- faults injected: 166 (kill-postgres 26, kill-server 48, kill-worker 69, pause-worker 23)
- all runs finished 5m1s after the chaos period ended

| check | result |
|---|---|
| runs started / completed with the expected result | 3600 / 3599 |
| lost or unfinished runs | 1 |
| wrong results | 0 |
| history violations (35994 events checked) | 0 |
| finished steps re-run (18000 steps, 18070 executions) | 0 |
| signal violations | 0 |
| dead-lettered tasks | 0 |
| re-executions in the at-least-once window (allowed) | 73 |
- chaos-002878: status running
