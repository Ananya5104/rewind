#!/usr/bin/env bash
# Verifies the README quickstart from a clean clone of the current commit:
#   git clone -> docker compose up -> start the greet workflow -> check result.
# Also kills the worker during the workflow's sleep to show recovery.
# Uses its own compose project name and host ports, so it does not disturb a
# stack you already have running.
set -euo pipefail
export MSYS_NO_PATHCONV=1
repo="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d)"
project="rewind-qs-$$"
export REWIND_PG_PORT=25433 REWIND_GRPC_PORT=27233 REWIND_HTTP_PORT=27280

cleanup() {
  (cd "$work/rewind" 2>/dev/null && docker compose -p "$project" down -v --remove-orphans >/dev/null 2>&1) || true
  rm -rf "$work"
}
trap cleanup EXIT

echo "== cloning $(git -C "$repo" rev-parse --short HEAD) into a clean directory"
git clone -q "$repo" "$work/rewind"
cd "$work/rewind"

echo "== docker compose up"
docker compose -p "$project" up -d --build --wait server postgres
docker compose -p "$project" up -d worker

echo "== start greet and kill the worker during its sleep"
id=$(docker compose -p "$project" exec -T server rewind start greet '{"name":"Ada"}')
echo "run $id"
sleep 1.5
docker compose -p "$project" kill -s SIGKILL worker >/dev/null
docker compose -p "$project" up -d worker >/dev/null   # 'restart: unless-stopped' does not apply to kills by compose

out=$(timeout 90 bash -c "until docker compose -p $project exec -T server rewind show $id | grep -q '^status   completed'; do sleep 0.5; done; docker compose -p $project exec -T server rewind show $id")
echo "$out"
echo "$out" | grep -q 'result   "HELLO, ADA!"' || { echo "FAIL: unexpected result"; exit 1; }
n=$(docker compose -p "$project" logs worker | grep -c "\[greet $id\] composing greeting" || true)
[ "$n" = "1" ] || { echo "FAIL: compose-greeting ran $n times"; exit 1; }
echo "== QUICKSTART OK (worker killed mid-run; first step ran once)"
