package requestcapture

import (
	"context"
	"net/http"
	"runtime/metrics"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// BenchmarkCapturePipeline exercises only the diagnostic hooks. The full
// server is measured separately so HTTP and provider costs can be isolated.
func BenchmarkCapturePipeline(b *testing.B) {
	body := []byte(`{"model":"routed","input":"` + strings.Repeat("word ", 810) + `","api_key":"private"}`)
	reply := []byte(`{"type":"response.completed","response":{"status":"completed"}}`)
	seed := seedFor("81f2c681-7e07-4508-bd93-42da530d481f")
	ctx := b.Context()
	type depthKey int
	for i := range 24 {
		ctx = context.WithValue(ctx, depthKey(i), true)
	}
	parts := []string{"client.request.body", "upstream.request.body", "upstream.response.body", "client.response.body"}
	for _, mode := range []string{"disabled", "miss", "metadata", "matched", "failures"} {
		b.Run(mode, func(b *testing.B) {
			var store Store
			defer store.Close()
			status := http.StatusOK
			opt := Options{Mode: "continuous", Parts: parts}
			switch mode {
			case "miss":
				opt.Filters.Paths = []string{"/v1/messages"}
			case "metadata":
				opt.Parts = nil
			case "failures":
				opt.Filters.Outcome = "failed"
				status = http.StatusBadGateway
			}
			if mode != "disabled" {
				if _, err := store.Start(testKey, opt, config.RequestCapturePolicy{}); err != nil {
					b.Fatal(err)
				}
			}
			wait := func() float64 {
				samples := []metrics.Sample{{Name: "/sync/mutex/wait/total:seconds"}}
				metrics.Read(samples)
				return samples[0].Value.Float64()
			}
			b.ReportAllocs()
			initial := wait()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					var r *Record
					if s := store.Active(); s != nil && s.Accepts(seed.Path, seed.KeyID) {
						r = s.Begin(seed)
						r.ClientRequest(jsonH, body)
					}
					attempt, dispatch := WithAttempt(WithRecord(ctx, r), "idx", "example", "routed")
					ObserveModel(attempt, body)
					w := OpenSend(attempt, "HTTP", jsonH, body)
					w.Response(status, jsonH)
					w.Write(reply)
					w.Finish(nil)
					dispatch.End(nil)
					r.ClientStart(jsonH, status)
					r.ClientWrite(reply)
					r.Finish(status, "")
				}
			})
			b.StopTimer()
			b.ReportMetric((wait()-initial)*1e9/float64(b.N), "mutex-ns/op")
			if s := store.Active(); s != nil {
				info := s.Info(testKey)
				if info.Active != 0 || info.Retained > s.limit || info.Completed > info.Records {
					b.Fatal(info)
				}
				b.ReportMetric(float64(info.Retained), "reserved-B")
				b.ReportMetric(float64(info.Dropped), "dropped")
				b.ReportMetric(float64(info.Truncated), "gaps")
			}
		})
	}
}
