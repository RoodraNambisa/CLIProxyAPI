package usage

import (
	"reflect"
	"strings"
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestCostsArchivePreservesBreakdownsAndRepricing(t *testing.T) {
	stats := NewRequestStatistics()
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-72 * time.Hour)
	next := base.Add(24 * time.Hour)
	recordCostTestUsage(stats, base.Add(time.Minute), "api-a", "Model-A", false, TokenStats{CachedTokens: 10})
	recordCostTestUsage(stats, base.Add(2*time.Minute), "api-b", "model-b", true, TokenStats{OutputTokens: 5})
	recordCostTestUsage(stats, base.Add(time.Hour), "api-a", "Model-A", false, TokenStats{TotalTokens: 20})
	stats.Record(nil, coreusage.Record{
		APIKey: "api-a", Model: "Model-A", AuthIndex: "auth-b", RequestedAt: base.Add(time.Hour),
		Auxiliary: true, Detail: coreusage.Detail{OutputTokens: 3, ReasoningTokens: 2},
	})
	recordCostTestUsage(stats, next, "api-a", "Model-A", false, TokenStats{InputTokens: 1})
	recordCostTestUsage(stats, next.Add(time.Minute), "api-a", "Model-A", true, TokenStats{InputTokens: 1})
	recordCostTestUsage(stats, next.Add(time.Hour), "api-b", "Model-A", false, TokenStats{InputTokens: 7, CachedTokens: 2})

	prices := map[string]ModelPrice{"model-a": {InputPerMillion: 0.4, OutputPerMillion: 2, CachedInputPerMillion: 0.5}}
	repriced := map[string]ModelPrice{
		"model-a": {InputPerMillion: 5, OutputPerMillion: 10, CachedInputPerMillion: 1},
		"model-b": {OutputPerMillion: 3},
	}
	queries := []CostQuery{
		{Prices: prices},
		{Bucket: BucketHour, Prices: prices},
		{Bucket: BucketHour, Prices: repriced, TimeRange: TimeRange{To: next.Add(2 * time.Hour)}},
		{Bucket: BucketDay, Prices: repriced, TimeRange: TimeRange{From: base.Add(time.Hour), To: next.Add(time.Hour)}},
		{Bucket: BucketHour, Prices: repriced, TimeRange: TimeRange{To: next}},
		{Bucket: BucketHour, Prices: prices, TimeRange: TimeRange{From: next.Add(time.Hour)}},
	}
	want := make([]CostResult, len(queries))
	for i, query := range queries {
		want[i] = stats.Costs(query)
	}
	if want[0].Total.AmountMicros != 15 || want[2].Total.AmountMicros != 92 {
		t.Fatalf("original and updated costs = %d, %d micros", want[0].Total.AmountMicros, want[2].Total.AmountMicros)
	}
	for _, window := range []struct{ limit, days, removed int }{{2, 0, 5}, {0, 1, 2}} {
		if n := stats.SetMemoryRetention(window.limit, window.days); n != window.removed {
			t.Fatalf("window %+v removed %d details", window, n)
		}
		for i, query := range queries {
			got := stats.Costs(query)
			got.AsOf = want[i].AsOf
			if !reflect.DeepEqual(got, want[i]) {
				t.Errorf("window %+v query %d changed after eviction:\ngot  %+v\nwant %+v", window, i, got, want[i])
			}
		}
	}
}

func TestCostsArchivePartialEdgesOnlyIncludeCompleteRows(t *testing.T) {
	stats := NewRequestStatistics()
	stats.SetMemoryRetention(1, 0)
	base := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	at := func(minutes int) time.Time { return base.Add(time.Duration(minutes) * time.Minute) }
	recordCostTestUsage(stats, at(5), "api-a", "model", false, TokenStats{InputTokens: 10})
	recordCostTestUsage(stats, at(15), "api-a", "model", false, TokenStats{InputTokens: 20})
	recordCostTestUsage(stats, at(20), "api-b", "model", false, TokenStats{InputTokens: 4})
	recordCostTestUsage(stats, at(30), "api-a", "model", false, TokenStats{InputTokens: 8})

	for _, tc := range []struct {
		r                TimeRange
		tokens, requests int64
		partial          bool
	}{
		{TimeRange{From: at(10)}, 12, 2, true},
		{TimeRange{To: at(15)}, 0, 0, true},
		{TimeRange{From: at(5), To: at(15).Add(time.Nanosecond)}, 30, 2, false},
		{TimeRange{From: at(15).Add(time.Nanosecond)}, 12, 2, false},
		{TimeRange{To: at(30)}, 34, 3, false},
	} {
		got := stats.Costs(CostQuery{TimeRange: tc.r, Bucket: BucketHour, Prices: map[string]ModelPrice{"model": {InputPerMillion: 1}}})
		if got.Truncated != tc.partial || got.Total.AmountMicros != tc.tokens || got.TotalTokens != tc.tokens ||
			got.Coverage.CalculatedRequests != tc.requests || got.Coverage.CalculatedTokens != tc.tokens ||
			len(got.Series) != 1 || got.Series[0].Cost != got.Total || !reflect.DeepEqual(got.Series[0].Coverage, got.Coverage) {
			t.Errorf("range %+v: got %+v", tc.r, got)
		}
	}
}

func TestCostsArchiveCompactedRowIsNotAssignedToAnotherBucket(t *testing.T) {
	stats := NewRequestStatistics()
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-usageHourRetention - 48*time.Hour)
	recordCostTestUsage(stats, base, "api", "model", false, TokenStats{InputTokens: 10})
	recordCostTestUsage(stats, base.Add(time.Hour), "api", "model", false, TokenStats{InputTokens: 20})
	recordCostTestUsage(stats, base.Add(2*time.Hour), "api", "model", false, TokenStats{InputTokens: 7})
	query := CostQuery{Bucket: BucketDay, Prices: map[string]ModelPrice{"model": {InputPerMillion: 1}}}
	before := stats.Costs(query)
	if removed := stats.SetMemoryRetention(1, 0); removed != 2 {
		t.Fatalf("removed %d details, want 2", removed)
	}
	day := stats.Costs(query)
	day.AsOf = before.AsOf
	if !reflect.DeepEqual(day, before) {
		t.Fatalf("daily costs changed: got %+v, want %+v", day, before)
	}
	query.Bucket = BucketHour
	hour := stats.Costs(query)
	if !hour.Truncated || hour.Total.AmountMicros != 37 || len(hour.Series) != 3 ||
		len(hour.ByAPI) != 1 || hour.ByAPI[0].Cost != hour.Total || len(hour.ByModel) != 1 || hour.ByModel[0].Cost != hour.Total {
		t.Fatalf("hourly summary = %+v", hour)
	}
	for i, want := range []int64{0, 0, 7} {
		if entry := hour.Series[i]; entry.Cost.AmountMicros != want || entry.TotalTokens != want || entry.RoundingAdjustmentMicros != 0 {
			t.Errorf("bucket %d = %+v, want %d micros", i, entry, want)
		}
	}
}

func TestCostsArchiveLifetimeIncludesRetainedUsageBeforeSeries(t *testing.T) {
	stats := NewRequestStatistics()
	last := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	first := last.Add(-usageHourRetention - 24*time.Hour)
	recordCostTestUsage(stats, first, "api-a", "model", false, TokenStats{InputTokens: 100})
	recordCostTestUsage(stats, last.Add(-1000*time.Hour), "api-b", "model", false, TokenStats{InputTokens: 10})
	recordCostTestUsage(stats, last.Add(-999*time.Hour), "api-b", "model", false, TokenStats{InputTokens: 1})
	recordCostTestUsage(stats, last, "api-b", "model", false, TokenStats{InputTokens: 2})
	query := CostQuery{Bucket: BucketHour, Prices: map[string]ModelPrice{"model": {InputPerMillion: 2}}}
	if live := stats.Costs(query); !live.Truncated || live.Total.AmountMicros != 226 || len(live.Series) != maxUsageCostBuckets {
		t.Fatalf("live-only window changed: total=%+v buckets=%d", live.Total, len(live.Series))
	}
	// The first eviction leaves one live row outside the displayed window.
	// The next moves two more rows into the hourly archive across its edge.
	for _, tc := range []struct {
		limit int
		r     TimeRange
	}{
		{3, TimeRange{}},
		{1, TimeRange{To: last.Add(time.Hour)}},
		{1, TimeRange{From: first, To: last.Add(time.Nanosecond)}},
	} {
		stats.SetMemoryRetention(tc.limit, 0)
		query.TimeRange = tc.r
		got := stats.Costs(query)
		if !got.Truncated || len(got.Series) != maxUsageCostBuckets || got.From == nil || !got.From.Equal(first) ||
			got.Total.AmountMicros != 226 || got.TotalTokens != 113 || got.Coverage.CalculatedRequests != 4 ||
			len(got.ByModel) != 1 || got.ByModel[0].Cost != got.Total || len(got.ByAPI) != 2 ||
			got.ByAPI[0].Cost.AmountMicros != 200 || got.ByAPI[1].Cost.AmountMicros != 26 {
			t.Fatalf("range %+v: truncated=%v buckets=%d total=%+v coverage=%+v models=%+v APIs=%+v", tc.r, got.Truncated, len(got.Series), got.Total, got.Coverage, got.ByModel, got.ByAPI)
		}
		for i, entry := range got.Series {
			var want int64
			switch i {
			case 0:
				want = 2
			case maxUsageCostBuckets - 1:
				want = 4
			}
			if entry.Cost.AmountMicros != want || entry.RoundingAdjustmentMicros != 0 {
				t.Fatalf("bucket %d = %+v, want %d micros without adjustments", i, entry, want)
			}
		}
	}
	query.TimeRange = TimeRange{To: last}
	if got := stats.Costs(query); !got.Truncated || got.Total.AmountMicros != 222 || got.Coverage.TotalRequests != 3 {
		t.Fatalf("to-only query with a newer record: total=%+v coverage=%+v", got.Total, got.Coverage)
	}
}

func TestCostsArchiveOverflowDoesNotTruncateLiveOnlyRange(t *testing.T) {
	stats := NewRequestStatistics()
	stats.SetMemoryRetention(1, 0)
	last := time.Now().UTC().Truncate(time.Hour)
	recordCostTestUsage(stats, last.Add(-time.Hour), strings.Repeat("a", archiveDimensionBytes+1), "model", false, TokenStats{InputTokens: 9})
	recordCostTestUsage(stats, last, "api", "model", false, TokenStats{InputTokens: 1})
	query := CostQuery{Prices: map[string]ModelPrice{"model": {InputPerMillion: 2}}}
	if all := stats.Costs(query); !all.Truncated || all.Total.AmountMicros != 20 || all.Coverage.CalculatedRequests != 2 {
		t.Fatalf("archive overflow = %+v", all)
	}
	query.TimeRange.From = last
	if live := stats.Costs(query); live.Truncated || live.Total.AmountMicros != 2 || live.Coverage.CalculatedRequests != 1 {
		t.Fatalf("live range = %+v", live)
	}
}
