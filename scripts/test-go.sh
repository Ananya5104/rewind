#!/usr/bin/env bash
# Run the Go test suite inside a Linux container (needed for signal-based
# crash tests). Extra arguments are passed to `go test`; default is ./...
set -euo pipefail
cd "$(dirname "$0")/.."
args=("$@")
if [ ${#args[@]} -eq 0 ]; then args=(./... -count=1); fi
docker compose -f docker-compose.test.yml up -d --wait postgres-test >/dev/null
exec docker compose -f docker-compose.test.yml run --rm -T gotest go test "${args[@]}"
