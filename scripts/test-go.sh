#!/usr/bin/env bash
# Run the Go test suite inside a Linux container (needed for signal-based
# crash tests). Extra arguments are passed to `go test`; default is ./...
set -euo pipefail
cd "$(dirname "$0")/.."
args=("$@")
if [ ${#args[@]} -eq 0 ]; then args=(./... -count=1); fi
docker compose -f docker-compose.test.yml up -d --wait postgres-test >/dev/null
# The end-to-end tests run TypeScript workers. JS dependencies live in a
# container volume and are reinstalled whenever package-lock.json changes.
exec docker compose -f docker-compose.test.yml run --rm -T gotest sh -c '
  h=$(sha1sum package-lock.json | cut -c1-40)
  if [ "$(cat node_modules/.lockhash 2>/dev/null)" != "$h" ]; then
    npm ci --no-audit --no-fund >/dev/null && echo "$h" > node_modules/.lockhash
  fi
  exec go test "$@"' sh "${args[@]}"
