#!/usr/bin/env bash
# Keep performance probes local and reproducible. Check memory and frame sizes
# only. Timing varies across hosts, and is retained in the job log for review.
set -euo pipefail
cd "$(dirname "$0")/.."
export LC_ALL=C
export GOMAXPROCS=2

run() {
  go test -mod=readonly -run '^$' -count=1 -benchmem -benchtime=64x -bench "$2" "$1"
}

{
  run ./sdk/cliproxy/auth '^(BenchmarkManagerPickNext1000|BenchmarkSessionBindingList)$' &&
  run ./internal/usage '^BenchmarkUsageDetailSearch$/^10000$/^(default|miss|last)$' &&
  run ./sdk/api/handlers/openai '^BenchmarkResponsesInterruptContinuation$/^(normal|delta|full)$/^1048576$'
} | awk -f tools/allocation-limits.awk
