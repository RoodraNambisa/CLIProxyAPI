package usage

import (
	"fmt"
	"testing"
	"time"
)

// Keep these inputs usable against pre-TPS versions to measure incremental cost.
func BenchmarkUsageOutputRate(b *testing.B) {
	now := time.Now().Truncate(time.Minute).UTC()
	d := RequestDetail{Timestamp: now.Add(-time.Second), RequestPath: "/v1/responses", AuthIndex: "account", Source: "provider", Stream: true,
		LatencyMs: 10000, TTFTMs: 8000, Tokens: TokenStats{InputTokens: 524288, CachedTokens: 458752, OutputTokens: 900, ReasoningTokens: 800, TotalTokens: 525188}}
	b.Run("Bucket", func(b *testing.B) {
		bucket := newUsageAggregateBucket()
		bucket.add("api", "model", d)
		b.ReportAllocs()
		for b.Loop() {
			bucket.add("api", "model", d)
		}
	})
	b.Run("Rolling4096", func(b *testing.B) {
		s := NewRequestStatistics()
		s.SetMemoryRetention(4096, 0)
		rows := make([]preparedUsageRecord, 64)
		for i := range rows {
			rows[i] = preparedUsageRecord{"api", "model", d}
			rows[i].detail.AuthIndex = fmt.Sprintf("cred-%d", i)
		}
		for range 64 {
			s.recordPreparedBatch(rows)
		}
		b.ReportAllocs()
		for b.Loop() {
			s.recordPreparedBatch(rows)
		}
	})
	s := NewRequestStatistics()
	rows := make([]preparedUsageRecord, 12000)
	for i := range rows {
		detail := d
		detail.AuthIndex = fmt.Sprintf("credential-%02d", i%32)
		detail.Timestamp = now.Add(-time.Duration(len(rows)-i) * time.Second)
		rows[i] = preparedUsageRecord{fmt.Sprintf("api-%d", i%3), fmt.Sprintf("model-%d", i%7), detail}
	}
	s.recordPreparedBatch(rows)
	s.Summary()
	b.Run("Summary", func(b *testing.B) {
		r := TimeRange{From: now.Add(-time.Hour), To: now}
		b.ReportAllocs()
		for b.Loop() {
			s.SummaryForRangeWithoutSources(r)
		}
	})
	b.Run("Rates30m", func(b *testing.B) {
		q := RatesQuery{WindowMinutes: 30, SparklineMinutes: 30}
		b.ReportAllocs()
		for b.Loop() {
			s.ratesAt(q, now)
		}
	})
	b.Run("Details200", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.Details(DetailQuery{Limit: 200})
		}
	})
}
