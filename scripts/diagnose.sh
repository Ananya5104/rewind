#!/usr/bin/env bash
# Where does the time go under load? Starts the bench stack, runs the load
# generator at one rate, and every 2 s samples (a) what Postgres sessions are
# doing (pg_stat_activity wait events) and (b) CPU per container. Output in
# bench/diagnose-<rate>-<timestamp>.txt.
#   ./scripts/diagnose.sh 300 [seconds]
set -euo pipefail
cd "$(dirname "$0")/.."
rate=${1:-300}; secs=${2:-40}
out="bench/diagnose-${rate}-$(date +%Y%m%d-%H%M%S).txt"
export GIT_COMMIT="$(git rev-parse --short HEAD)"
dc() { docker compose -f docker-compose.bench.yml "$@"; }
dc down -v --remove-orphans >/dev/null 2>&1 || true
dc --profile bench build --quiet
dc up -d --wait postgres server >/dev/null   # BENCH_* env knobs apply (see bench.sh)
dc up -d worker >/dev/null
sleep 3
trap 'dc down -v --remove-orphans >/dev/null 2>&1' EXIT
dc run --rm -T loadgen -rates "$rate" -duration "${secs}s" -warmup 5s -drain 30s -out /tmp >"$out.loadgen" 2>&1 &
lg=$!
{
  echo "# diagnose rate=$rate commit=$GIT_COMMIT"
  for i in $(seq 1 $((secs / 2))); do
    echo "== t=$((i * 2))s"
    dc exec -T postgres psql -U rewind -d rewind -At -F ' | ' -c "
      SELECT count(*), coalesce(wait_event_type,'-'), coalesce(wait_event,'CPU/none'), state,
             left(regexp_replace(query, '\s+', ' ', 'g'), 70)
      FROM pg_stat_activity WHERE datname = 'rewind' AND pid <> pg_backend_pid()
      GROUP BY 2,3,4,5 ORDER BY 1 DESC LIMIT 8"
    docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' | grep rewind-bench
    sleep 2
  done
} >"$out" 2>&1
wait $lg || true
cat "$out.loadgen" >>"$out"; rm -f "$out.loadgen"
echo "wrote $out"
