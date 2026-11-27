#!/usr/bin/env bash
# Step 5's scripted scenario against the running docker compose stack:
# break the sample agent, fix it by forking from its timeline, report reuse.
#   docker compose up -d --build && ./scripts/debugger-scenario.sh
# Then open http://localhost:7280 to see both runs in the debugger.
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose exec -T worker sh -c 'REWIND_HTTP=http://server:7280 node examples/worker/src/scenario.ts'
