#!/usr/bin/env bash
# Run the Go test suite inside a Linux container (needed for signal-based
# crash tests). Extra arguments are passed to `go test`; default is ./...
set -euo pipefail
cd "$(dirname "$0")/.."
args=("$@")
if [ ${#args[@]} -eq 0 ]; then args=(./... -count=1); fi
docker compose -f docker-compose.test.yml up -d --wait postgres-test >/dev/null
# The end-to-end tests run TypeScript workers; install JS deps if missing.
exec docker compose -f docker-compose.test.yml run --rm -T gotest sh -c   '[ -d node_modules/@grpc/grpc-js ] || npm ci --no-audit --no-fund >/dev/null; exec go test "$@"' sh "${args[@]}"
