#!/usr/bin/env bash
# Measures archiving: creates ~18 000 finished runs (300/s for 60 s), then
# reports hot-table sizes before and after `rewind archive --older-than 0s`,
# how long archiving took, and that an archived run is still readable.
set -euo pipefail
cd "$(dirname "$0")/.."
dc() { docker compose -f docker-compose.bench.yml "$@"; }
dc down -v --remove-orphans >/dev/null 2>&1 || true
dc --profile bench build --quiet
dc up -d --wait postgres server >/dev/null
dc up -d worker >/dev/null
sleep 3
trap 'dc down -v --remove-orphans >/dev/null 2>&1' EXIT
dc run --rm -T loadgen -rates 300 -duration 60s -warmup 5s -drain 60s -out /tmp >/dev/null 2>&1
sizes() {
  dc exec -T postgres psql -U rewind -d rewind -At -F ' ' -c "
    SELECT rpad(t, 18), lpad(pg_size_pretty(coalesce((SELECT sum(pg_total_relation_size(relid))
                                             FROM pg_partition_tree(t::regclass)), pg_total_relation_size(t::regclass))), 8)
    FROM unnest(ARRAY['workflow_runs','workflow_events','jobs','archived_runs','archived_events']) t" |
  awk '{print "  "$1" "$2" "$3}'
  dc exec -T postgres psql -U rewind -d rewind -At -c "
    SELECT '  rows: runs=' || (SELECT count(*) FROM workflow_runs) || ' events=' || (SELECT count(*) FROM workflow_events)
        || ' jobs=' || (SELECT count(*) FROM jobs) || ' archived_runs=' || (SELECT count(*) FROM archived_runs)"
}
id=$(dc exec -T postgres psql -U rewind -d rewind -At -c "SELECT id FROM workflow_runs WHERE status='completed' LIMIT 1")
echo "before archiving:"; sizes
start=$(date +%s%N)
dc exec -T server rewind archive --older-than 0s --batch 1000
end=$(date +%s%N)
echo "archiving took $(( (end - start) / 1000000 )) ms (wall clock, including docker exec)"
dc exec -T postgres psql -U rewind -d rewind -q -c "VACUUM (ANALYZE) workflow_runs, workflow_events, jobs"
echo "after archiving (+ VACUUM; space is reused, not returned to the OS):"; sizes
echo "archived run still readable:"; dc exec -T server rewind show "$id" | head -4
