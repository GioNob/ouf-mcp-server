#!/usr/bin/env bash
set -euo pipefail

test "$(go env GOVERSION)" = "go1.27.5" || { echo "Go 1.27.5 is required" >&2; exit 1; }
test -z "$(gofmt -l cmd internal)" || { echo "gofmt changes required" >&2; gofmt -d cmd internal; exit 1; }
python3 -m unittest scripts.test_r4a_managed_upload_mode scripts.test_r4a_attachment_rollout
go vet ./...
go test -count=1 ./...
go test -count=1 -race ./...
mkdir -p build
go build -trimpath -o build/ouf-mcp ./cmd/ouf-mcp
./scripts/verify-no-legacy.sh
! grep -REn '\\ir|\\i ' internal/adapter/postgres/migrations
test "$(grep -c 'pg.Migrate(ctx' cmd/ouf-mcp/main.go)" -eq 1
