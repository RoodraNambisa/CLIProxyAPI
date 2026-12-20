#!/usr/bin/env bash
# Run the same checks locally as in pull requests, without changing the checkout.
set -euo pipefail
cd "$(dirname "$0")/.."

unformatted=$(git ls-files -z -- '*.go' | xargs -0 gofmt -l)
if [[ -n "$unformatted" ]]; then
  printf 'Run gofmt on the following files\n%s\n' "$unformatted" >&2
  exit 1
fi

go mod verify
go run -mod=readonly ./tools/structure -check
go vet -mod=readonly ./...
go test -mod=readonly -p 2 ./...
bash tools/verify-performance.sh

out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
CGO_ENABLED=0 go build -mod=readonly -trimpath -buildvcs=false -o "$out/cli-proxy-api" ./cmd/server
