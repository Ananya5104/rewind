# Chaos run 20261127-144852 — PASS

- chaos duration: 15m0s, load: 4.0 workflows/s, seed: 1795771132861203100
- faults injected: 169 (kill-postgres 22, kill-server 51, kill-worker 71, pause-worker 25)
- all runs finished 2s after the chaos period ended

| check | result |
|---|---|
| runs started / completed with the expected result | 3599 / 3599 |
| lost or unfinished runs | 0 |
| wrong results | 0 |
| history violations (35990 events checked) | 0 |
| finished steps re-run (17995 steps, 18067 executions) | 0 |
| signal violations | 0 |
| dead-lettered tasks | 0 |
| re-executions in the at-least-once window (allowed) | 72 |
