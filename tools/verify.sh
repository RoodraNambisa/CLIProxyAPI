#!/usr/bin/env bash
# Run the same checks locally as in pull requests, without changing the checkout.
set -euo pipefail
cd "$(dirname "$0")/.."

if (( $# > 1 )) || [[ -n "${1:-}" && "$1" != "--ci" ]]; then
  echo 'Usage: bash tools/verify.sh [--ci]' >&2
  exit 2
fi

unformatted=$(git ls-files -z -- '*.go' | xargs -0 gofmt -l)
if [[ -n "$unformatted" ]]; then
  printf 'Run gofmt on the following files\n%s\n' "$unformatted" >&2
  exit 1
fi

go run -mod=readonly ./tools/publiccheck -base "${PUBLICCHECK_BASE:-}"
go mod verify
go mod tidy -diff
go run -mod=readonly ./tools/structure -check
go vet -mod=readonly ./...
go test -mod=readonly -p 2 ./...
bash tools/verify-performance.sh

out=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$out"' EXIT
CGO_ENABLED=0 go build -mod=readonly -trimpath -buildvcs=false -o "$out/cli-proxy-api" ./cmd/server

# The end-to-end check sends SIGINT to the native binary and verifies the
# post-shutdown snapshot in a disposable home. Windows needs different signals.
if [[ "$(go env GOHOSTOS)" != windows ]]; then
  go test -mod=readonly -count=1 -run '^TestUsageRestartRecovery$' ./test \
    -args -recovery-server "$out/cli-proxy-api"
fi

# The standalone server job and paired panel build use the same race suite.
if [[ "${1:-}" == "--ci" ]]; then
  go test -mod=readonly -race -count=1 -p 2 \
    ./sdk/cliproxy/usage ./internal/usage ./sdk/cliproxy/auth \
    ./internal/api/handlers/management
fi
