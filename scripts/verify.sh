#!/usr/bin/env bash
set -euo pipefail

test "$(go env GOVERSION)" = "go1.27.5" || { echo "Go 1.27.5 is required" >&2; exit 1; }
test -z "$(gofmt -l cmd internal)" || { echo "gofmt changes required" >&2; gofmt -d cmd internal; exit 1; }
python3 -m unittest scripts.test_r4a_managed_upload_mode scripts.test_r4a_attachment_rollout
go vet ./...
packages=(./...)
if [[ ${1:-} == --kernel-in-matrix ]]; then
  all=$(go list ./...)
  kernel=$(go list ./internal/kernel)
  rest=$(grep -Fxv "$kernel" <<< "$all")
  mapfile -t packages <<< "$rest"
fi
go test "${packages[@]}"
go test -race -timeout 20m "${packages[@]}"
mkdir -p build
go build -trimpath -o build/ouf-mcp ./cmd/ouf-mcp
./scripts/verify-no-legacy.sh
! grep -REn '\\ir|\\i ' internal/adapter/postgres/migrations
test "$(grep -c 'pg.Migrate(ctx' cmd/ouf-mcp/main.go)" -eq 1
