package helps

import (
	"runtime"
	"strings"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// Measure only the existing request and event observers. Build immutable fixtures
// once so neither network I/O nor constructing a transcript dominates the sample.
func BenchmarkPersistentUsage(b *testing.B) {
	const native = `"reasoning":{"effort":"disabled"}`
	const public = `"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"}]`
	const regular = `"reasoning":{"effort":"high"}`
	const start = `{"model":"fixture","input":[{"role":"user","content":"`
	const end = `"}],`
	echo := []byte(`{"type":"response.completed","response":{"model":"fixture","reasoning":{"effort":"disabled"},"status":"completed"}}`)
	cutoff := []byte(`{"type":"response.completed","response":{"status":"completed","output":[{"type":"reasoning_deadline","deadline":"2035-01-01T00:00:00Z","reason":"activated"}]}}`)
	delta := []byte(`{"type":"response.output_text.delta","delta":"token"}`)
	for _, tc := range []struct {
		name, settings        string
		size, deltas, workers int
	}{
		{"ordinary", regular, 4096, 0, 1},
		{"native", native, 4096, 0, 1},
		{"public", public, 4096, 0, 1},
		{"large_1MiB", native, 1 << 20, 0, 1},
		{"large_16MiB", public, 16 << 20, 0, 1},
		{"parallel_100", native, 4096, 0, 100},
		{"parallel_500", public, 4096, 0, 500},
		{"stream_10000", native, 4096, 10000, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			body := []byte(start + strings.Repeat("x", tc.size-len(start)-len(end)-len(tc.settings)-1) + end + tc.settings + "}")
			req := core.Request{Payload: body}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: body}
			last := echo
			if tc.settings == public {
				last = cutoff
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(body) + len(last) + tc.deltas*len(delta)))
			observe := func(r *UsageReporter) {
				r.SetCodexClientRequest(req, opts, usage.TransportSSE)
				r.SetCodexOutbound(body, "openai-response")
				r.ObserveHTTPResponse(200, nil)
				for range tc.deltas {
					r.ObserveCodexResponse(delta, "response.output_text.delta")
				}
				r.ObserveCodexResponse(last, "response.completed")
			}
			if tc.workers == 1 {
				r := &UsageReporter{provider: "codex"}
				for b.Loop() {
					observe(r)
				}
				return
			}
			b.SetParallelism(max(1, tc.workers/runtime.GOMAXPROCS(0)))
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				r := &UsageReporter{provider: "codex"}
				for pb.Next() {
					observe(r)
				}
			})
		})
	}
}
