# A renamed or skipped benchmark must not silently turn off a limit.
function limit(name, bytes, allocations, low, high) {
  byte_max[name] = bytes
  alloc_max[name] = allocations
  payload_min[name] = low
  payload_max[name] = high
}

function fail(name, reason) {
  print "Performance check failed for " name " (" reason ")" > "/dev/stderr"
  failed = 1
}

BEGIN {
  limit("BenchmarkManagerPickNext1000", 2048, 20)
  limit("BenchmarkSessionBindingList/all", 1310720, 5000)
  limit("BenchmarkSessionBindingList/one", 131072, 350)
  search = "BenchmarkUsageDetailSearch/10000/"
  limit(search "default", 262144, 12)
  limit(search "miss",     49152, 10)
  limit(search "last",    262144, 12)
  ws = "BenchmarkResponsesInterruptContinuation/"
  limit(ws "normal/1048576", 2048, 24, 64, 512)
  limit(ws "delta/1048576",  2048, 24, 64, 512)
  limit(ws "full/1048576", 2621440, 24, 1048576, 1049088)
}

{ print }
/^Benchmark/ {
  name = $1
  sub(/-[0-9]+$/, "", name)
  if (!(name in byte_max)) next
  if (++seen[name] != 1) fail(name, "duplicate measurement")
  if ($2 !~ /^[1-9][0-9]*$/) fail(name, "missing iteration count")
  for (key in metric) delete metric[key]
  for (i = 4; i <= NF; i += 2) {
    if ($(i-1) ~ /^[0-9]+([.][0-9]+)?$/) metric[$i] = $(i-1) + 0
  }
  if (!("B/op" in metric) || metric["B/op"] > byte_max[name])
    fail(name, "expected at most " byte_max[name] " B/op")
  if (!("allocs/op" in metric) || metric["allocs/op"] > alloc_max[name])
    fail(name, "expected at most " alloc_max[name] " allocs/op")
  if (payload_max[name]) {
    if (metric["history-B"] < 1048576) fail(name, "missing retained history")
    if (metric["payload-B/op"] < payload_min[name] || metric["payload-B/op"] > payload_max[name])
      fail(name, "unexpected frame length")
  }
}

END {
  for (name in byte_max) if (!(name in seen)) fail(name, "missing benchmark")
  if (failed) exit 1
}
