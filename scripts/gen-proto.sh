#!/usr/bin/env bash
# Regenerate Go code from proto/ inside a container (no local protoc needed).
# Output is committed under gen/. The TypeScript SDK loads the .proto at runtime.
set -euo pipefail
cd "$(dirname "$0")/.."
# Git Bash on Windows rewrites /paths in arguments; WSL and Linux do not.
export MSYS_NO_PATHCONV=1
HOST_DIR="$(pwd -W 2>/dev/null || pwd)"
docker run --rm -v "$HOST_DIR":/src -w /src golang:1.27-bookworm bash -c '
  set -e
  apt-get update -qq >/dev/null && apt-get install -y -qq protobuf-compiler >/dev/null
  go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
  go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
  protoc --version
  protoc -I proto \
    --go_out=gen --go_opt=paths=source_relative \
    --go-grpc_out=gen --go-grpc_opt=paths=source_relative \
    proto/rewind/v1/rewind.proto
  mkdir -p gen/rewindv1 && mv gen/rewind/v1/*.go gen/rewindv1/ && rm -rf gen/rewind
'
