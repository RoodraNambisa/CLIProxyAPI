package helps

import (
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

// Include response IDs, credential/session boundaries, the bounded continuation
// store and the final usage record. Each worker owns an independent chain.
func BenchmarkPersistentUsageLifecycle(b *testing.B) {
	const first = `{"type":"response.created","response":{"status":"in_progress","id":"resp_`
	const last = `{"type":"response.completed","response":{"status":"completed","id":"resp_`
	const evidence = `,"output":[{"type":"reasoning_deadline","reason":"activated","deadline":"2035-01-01T00:00:00Z"}]`
	const public = `"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"}]`
	const native = `"reasoning":{"effort":"disabled"}`
	const standard = `"reasoning":{"effort":"high"}`
	const requestPrefix = `{"model":"fixture","input":[{"type":"function_call_output","call_id":"c","output":"ok"}],`
	for _, tc := range []struct {
		name, mode string
		workers    int
	}{
		{"ordinary", standard, 1}, {"codex", native, 1}, {"public", public, 1}, {"public_100", public, 100}, {"public_500", public, 500},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var cache ResponseDeadlines
			var workers atomic.Uint32
			wire, _ := http.NewRequest(http.MethodPost, "https://fixture.invalid/v1/responses", nil)
			wire.Header.Set("Authorization", "Bearer fixture")
			b.ReportAllocs()
			run := func(pb *testing.PB) {
				session := "s" + strconv.Itoa(int(workers.Add(1)))
				body := make([]byte, 0, 512)
				opened := make([]byte, 0, 128)
				done := make([]byte, 0, 512)
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse}
				at := time.Unix(1800000000, 0)
				for i := 0; pb == nil && b.Loop() || pb != nil && pb.Next(); i++ {
					body = append(body[:0], requestPrefix...)
					body = append(body, tc.mode...)
					if tc.mode == public && i > 0 {
						body = append(body, `,"previous_response_id":"resp_`...)
						body = strconv.AppendInt(body, int64(i-1), 10)
						body = append(body, '"')
					}
					body = append(body, '}')
					opened = append(opened[:0], first...)
					opened = strconv.AppendInt(opened, int64(i), 10)
					opened = append(opened, `"}}`...)
					done = append(done[:0], last...)
					done = strconv.AppendInt(done, int64(i), 10)
					done = append(done, '"')
					if tc.mode == public && i%32 == 0 {
						done = append(done, evidence...)
					}
					if tc.mode == native {
						done = append(done, `,"reasoning":{"effort":"disabled"}`...)
					}
					done = append(done, '}', '}')
					reporter := &UsageReporter{provider: "codex", authID: "slot", authIndex: "slot-1", apiKey: "fixture", model: "model", requestedAt: at}
					reporter.correlation.SessionID = session
					reporter.SetCodexClientRequest(core.Request{Payload: body}, opts, usage.TransportSSE)
					reporter.SetCodexOutbound(body, "openai-response")
					reporter.BindResponseDeadlines(wire, &cache)
					reporter.ObserveHTTPResponse(200, nil)
					reporter.ObserveCodexResponse(opened, "response.created")
					reporter.ObserveCodexResponse(done, "response.completed")
					record := reporter.buildRecord(usage.Detail{}, false)
					if record.Execution.Status != usage.StatusCompleted {
						b.Error("missing completion")
						return
					}
				}
			}
			if tc.workers == 1 {
				run(nil)
				return
			}
			b.SetParallelism(max(1, tc.workers/runtime.GOMAXPROCS(0)))
			b.ResetTimer()
			b.RunParallel(run)
		})
	}
}
