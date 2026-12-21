package usage

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

// Use -benchtime=Nx to compare windows with the same number of replacements.
// The million-row case is opt-in through -bench (it never runs in CI tests).
func BenchmarkUsageRetention(b *testing.B) {
	for _, capacity := range []int{10_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprintf("rows=%d", capacity), func(b *testing.B) {
			runtime.GC()
			var before, full, after runtime.MemStats
			runtime.ReadMemStats(&before)
			s := NewRequestStatistics()
			s.SetMemoryRetention(capacity, 0)
			base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
			var batch [128]preparedUsageRecord
			for i := range batch {
				batch[i] = preparedUsageRecord{apiName: "api", modelName: "model", detail: RequestDetail{
					Source: "fixture", ClientIP: "192.0.2.1", AuthIndex: fmt.Sprintf("auth-%d", i%16),
					RequestMethod: "POST", RequestPath: "/v1/responses", Tokens: TokenStats{InputTokens: 100, OutputTokens: 20, CachedTokens: 50, TotalTokens: 120},
				}}
			}
			record := func(start, n int) {
				for j := 0; j < n; {
					values := batch[:min(len(batch), n-j)]
					for i := range values {
						// Deterministic out-of-order completions.
						values[i].detail.Timestamp = base.Add(time.Duration((start+j+i)^7) * time.Microsecond)
					}
					s.recordPreparedBatch(values)
					j += len(values)
				}
			}
			record(0, capacity)
			s.window.index.sortLocked()
			runtime.GC()
			runtime.ReadMemStats(&full)
			b.ReportAllocs()
			b.ResetTimer()
			record(capacity, b.N)
			b.StopTimer()
			if s.DetailCount() != capacity || s.Meta().TotalRequests != int64(capacity+b.N) {
				b.Fatal("bounded window lost usage")
			}
			s.SetMemoryRetention(1000, 0)
			runtime.GC()
			runtime.ReadMemStats(&after)
			b.ReportMetric(float64(int64(full.HeapAlloc)-int64(before.HeapAlloc))/1048576, "MiB-full")
			b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/1048576, "MiB-after-shrink")
			runtime.KeepAlive(s)
		})
	}
}

func BenchmarkCredentialCostPage(b *testing.B) {
	for _, size := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("catalog=%d", size), func(b *testing.B) {
			s := NewRequestStatistics()
			ids := make([]string, 0, 50)
			sample := RequestDetail{Timestamp: time.Now().UTC(), Tokens: TokenStats{InputTokens: 1000, OutputTokens: 100, CachedTokens: 100, TotalTokens: 1100}}
			for i := range size {
				sample.AuthIndex = fmt.Sprintf("account-%06d", i)
				s.window.updateAuthStats("model", &sample, sample.performance())
				if i%(size/50) == 0 {
					ids = append(ids, sample.AuthIndex)
				}
			}
			prices := map[string]ModelPrice{"model": {InputPerMillion: 8, OutputPerMillion: 40, CachedInputPerMillion: .4}}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				summaries, costs := s.AuthSummariesWithCosts(ids, prices)
				if len(summaries) != 50 || costs[ids[0]].AmountMicros != 11240 {
					b.Fatal("partial page or wrong cost")
				}
			}
		})
	}
}
