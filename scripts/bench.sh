#!/usr/bin/env bash
# Repeatable benchmark: fresh stack, open-loop load at several rates, results
# written to bench/results/bench-<timestamp>[-label].{json,md}.
#
#   ./scripts/bench.sh                                   # default sweep
#   ./scripts/bench.sh -rates 50,100 -duration 30s       # loadgen flags pass through
#   BENCH_WORKERS=8 ./scripts/bench.sh -label 8workers   # stack knobs via env
#
# Stack knobs: BENCH_WORKERS (default 4), BENCH_WORKER_CONCURRENCY (32),
# BENCH_POOL (server DB pool size, 32), BENCH_MAX_BACKLOG (1000; 0 = off),
# BENCH_MAX_STARTS (concurrent start transactions, 8; 0 = off).
set -euo pipefail
cd "$(dirname "$0")/.."
export GIT_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
dc() { docker compose -f docker-compose.bench.yml "$@"; }
dc down -v --remove-orphans >/dev/null 2>&1 || true
dc --profile bench build --quiet   # profile: also rebuild loadgen
dc up -d --wait postgres server
dc up -d worker
sleep 3   # let workers connect
trap 'dc down -v --remove-orphans >/dev/null 2>&1' EXIT
dc run --rm -T loadgen "$@"
