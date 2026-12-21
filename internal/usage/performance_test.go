package usage

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestRequestTPSCountsReasoningOnceAndIncludesFirstTokenWait(t *testing.T) {
	base := RequestDetail{
		LatencyMs: 10000, TTFTMs: 8000, FirstPacketMs: 50, Stream: true,
		Tokens: TokenStats{InputTokens: 600000, CachedTokens: 599000, OutputTokens: 900, ReasoningTokens: 800},
	}
	cases := []struct {
		name   string
		change func(*RequestDetail)
		want   float64
	}{
		{"hidden reasoning", func(d *RequestDetail) {}, 90},
		{"no TTFT", func(d *RequestDetail) { d.TTFTMs = 0; d.Stream = false }, 90},
		{"no reasoning breakdown", func(d *RequestDetail) { d.Tokens.ReasoningTokens = 0 }, 90},
		{"only reasoning", func(d *RequestDetail) { d.Tokens.ReasoningTokens = 900 }, 90},
		{"reasoning greater than output", func(d *RequestDetail) { d.Tokens.ReasoningTokens = 901 }, 0},
		{"negative reasoning", func(d *RequestDetail) { d.Tokens.ReasoningTokens = -1 }, 0},
		{"no output", func(d *RequestDetail) { d.Tokens.OutputTokens = 0 }, 0},
		{"missing timing", func(d *RequestDetail) { d.LatencyMs = 0 }, 0},
		{"failure", func(d *RequestDetail) { d.Failed = true }, 0},
		{"upstream error", func(d *RequestDetail) { d.UpstreamStatusCode = 429 }, 0},
		{"client error", func(d *RequestDetail) { d.StatusCode = 499 }, 0},
		{"auxiliary", func(d *RequestDetail) { d.Auxiliary = true }, 0},
		{"no generation", func(d *RequestDetail) { d.Generate = coreusage.GenerateFlag(false) }, 0},
		{"incomplete", func(d *RequestDetail) { d.Execution.Status = coreusage.StatusIncomplete }, 0},
		{"cancelled", func(d *RequestDetail) { d.Execution.Status = coreusage.StatusCancelled }, 0},
		{"disconnected", func(d *RequestDetail) { d.Execution.Status = coreusage.StatusDisconnected }, 0},
		{"image attempt", func(d *RequestDetail) { d.ImageAggregation.Role = "attempt" }, 0},
		{"image delivery", func(d *RequestDetail) { d.ImageAggregation.Role = "delivery" }, 0},
		{"image path", func(d *RequestDetail) { d.RequestPath = "/v1/images/generations" }, 0},
		{"image output", func(d *RequestDetail) {
			d.Tokens.ModalityTokens = &coreusage.ModalityTokens{ImageOutputTokens: new(int64(8))}
		}, 0},
		{"audio output", func(d *RequestDetail) {
			d.Tokens.ModalityTokens = &coreusage.ModalityTokens{AudioOutputTokens: new(int64(1))}
		}, 0},
		{"image input", func(d *RequestDetail) {
			d.Tokens.ModalityTokens = &coreusage.ModalityTokens{ImageInputTokens: new(int64(200))}
		}, 90},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := base
			c.change(&d)
			summary := d.performance().summary()
			if c.want == 0 {
				if summary.TPS != 0 || summary.TPSSamples != 0 || summary.TPSDurationMs != 0 || summary.TPSOutputTokens != 0 {
					t.Fatalf("excluded request counted: %+v", summary)
				}
			} else if summary.TPS != c.want || summary.TPSSamples != 1 {
				t.Fatalf("unexpected speed: %+v", summary)
			}
		})
	}
}

func TestSharedTimingSampleAcrossBucketsAndRebuild(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Minute)
	stats := NewRequestStatistics()
	for _, failed := range []bool{false, true} {
		stats.recordPreparedLocked(preparedUsageRecord{
			apiName: "client", modelName: "model",
			detail: RequestDetail{
				Timestamp: now, AuthIndex: "auth", Source: "source", Failed: failed, LatencyMs: 900,
				Tokens: TokenStats{OutputTokens: 60, ReasoningTokens: 20, TotalTokens: 60},
			},
		}, now)
	}
	// Both requests contribute latency, but only the successful one contributes throughput.
	want := performanceTotals{LatencySamples: 2, TotalLatencyMs: 1800, TPSSamples: 1, TPSOutputTokens: 60, TPSDurationMs: 900}
	check := func(phase string) {
		t.Helper()
		client, auth := stats.window.apis["client"], stats.window.auths["auth"]
		if client.Timing != want || client.Models["model"].Timing != want || auth.Timing != want ||
			auth.Models["model"].Timing != want || stats.window.sources["source"].Timing != want || stats.window.models["model"].Timing != want {
			t.Fatalf("%s: lifetime projections disagree with the input sample", phase)
		}
		for step, series := range map[time.Duration]map[int64]*usageAggregateBucket{
			time.Minute: stats.window.timeline.minutes, time.Hour: stats.window.timeline.hours, 24 * time.Hour: stats.window.timeline.days,
		} {
			b := series[truncateAggregateTime(now, step).Unix()]
			if b == nil || b.Total.Timing != want || b.APIModels["client"]["model"].Timing != want ||
				b.AuthModels["auth"]["model"].Timing != want || b.AuthSources["auth"]["source"].Timing != want {
				t.Fatalf("%s: inconsistent timing for %v buckets", phase, step)
			}
		}
	}
	check("ingestion")
	stats.rebuildLocked()
	check("rebuild")
}

func TestPerformanceProjectionAndRetention(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Minute)
	s := NewRequestStatistics()
	record := func(offset int, api, auth, model string, output, reasoning, ms int64, failed bool) {
		s.Record(t.Context(), coreusage.Record{APIKey: api, AuthIndex: auth, Model: model,
			RequestedAt: now.Add(-time.Duration(offset) * time.Minute), Latency: time.Duration(ms) * time.Millisecond, TTFT: time.Duration(ms*8/10) * time.Millisecond,
			Failed: failed, Detail: coreusage.Detail{OutputTokens: output, ReasoningTokens: reasoning, InputTokens: 100}})
	}
	record(19, "a", "x", "one", 900, 800, 10000, false)
	record(10, "b", "x", "one", 200, 120, 1000, false)
	record(9, "b", "y", "one", 44, 0, 500, true)
	record(8, "b", "x", "two", 1000, 0, 0, false)
	record(7, "b", "y", "two", 0, 0, 1000, false)

	check := func(stats *RequestStatistics) {
		t.Helper()
		checkSpeed := func(label string, p PerformanceSummary, count int64, want float64) {
			t.Helper()
			if p.TPS != want || p.TPSSamples != count {
				t.Errorf("%s: got %+v, want %d at %v", label, p, count, want)
			}
		}
		summary := stats.SummaryWithoutSources()
		checkSpeed("global", summary.Performance, 2, 100)
		if p := summary.Performance; p.TPSDurationMs != 11000 || p.TPSOutputTokens != 1100 || p.TotalLatencyMs != 12500 || p.LatencySamples != 4 || p.AverageLatencyMs != 3125 {
			t.Fatalf("incorrect denominators: %+v", p)
		}
		checkSpeed("API", summary.APIs["a"].Performance, 1, 90)
		checkSpeed("API/model", summary.APIs["b"].Models["one"].Performance, 1, 200)
		checkSpeed("model", summary.Models["one"].Performance, 2, 100)
		checkSpeed("unmeasured", summary.Models["two"].Performance, 0, 0)
		byAuth, models, ok := stats.AuthModelSummariesForRange("x", TimeRange{})
		if !ok || len(models) != 2 || models[0].Model != "one" {
			t.Fatalf("credential models: %+v", models)
		}
		checkSpeed("credential", byAuth.Performance, 2, 100)
		checkSpeed("credential/model", models[0].Performance, 2, 100)
		checkSpeed("window", stats.ratesAt(RatesQuery{WindowMinutes: 30}, now).Performance, 2, 100)
		r := TimeRange{From: now.Add(-11 * time.Minute), To: now.Add(-9 * time.Minute)}
		checkSpeed("ranged model", stats.SummaryForRange(r).Models["one"].Performance, 1, 200)
		byAuth, models, ok = stats.AuthModelSummariesForRange("x", r)
		if !ok || len(models) != 1 || models[0].Model != "one" || byAuth.TotalRequests != 1 {
			t.Fatalf("ranged models: %+v %+v", byAuth, models)
		}
		checkSpeed("ranged credential", byAuth.Performance, 1, 200)
		checkSpeed("ranged credential/model", models[0].Performance, 1, 200)
		checkSpeed("ranged edge", stats.SummaryForRange(TimeRange{From: now.Add(-10*time.Minute - time.Second), To: now.Add(-10*time.Minute + time.Second)}).Performance, 1, 200)
	}
	check(s)
	rows := s.Details(DetailQuery{AuthIndex: "x"}).Items
	if len(rows) != 3 || rows[0].TPS != nil || rows[1].TPS == nil || *rows[1].TPS != 200 || rows[2].TPS == nil || *rows[2].TPS != 90 {
		t.Fatalf("request rates: %+v", rows)
	}
	s.SetMemoryRetention(4, 0)
	if s.DetailCount() != 4 {
		t.Fatal("fixture did not evict")
	}
	check(s)
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	if _, err := RewriteRequestStatisticsWithPolicy(path, s, PersistencePolicy{}); err != nil {
		t.Fatal(err)
	}
	snap, err := LoadSnapshotFile(path)
	if err != nil {
		t.Fatal(err)
	}
	restored := NewRequestStatistics()
	restored.MergeSnapshot(snap)
	check(restored)
	restored.PruneAuthIndexes(map[string]struct{}{"y": {}})
	if p := restored.Summary().Performance; p.TPS != 0 || p.TPSSamples != 0 || p.TotalLatencyMs != 1500 {
		t.Fatalf("pruned summaries: %+v", p)
	}
	if snap.Archive == nil || len(snap.Archive.Rows) != 1 {
		t.Fatal("expected an archived row")
	}
	row := &snap.Archive.Rows[0]
	actualDuration := row.Timing.TPSDurationMs
	row.Timing.TPSDurationMs = 1
	if row.valid() {
		t.Fatal("inconsistent timing for the same single sample accepted")
	}
	row.Timing.TPSDurationMs = actualDuration
	row.Timing.TPSOutputTokens++
	if row.valid() {
		t.Fatal("impossible speed counters accepted")
	}
	row.Timing = performanceTotals{}
	if !row.valid() {
		t.Fatal("archive from a pre-timing server rejected")
	}
	legacy := NewRequestStatistics()
	legacy.MergeSnapshot(snap)
	if p := legacy.Summary().Performance; p.TPSSamples != 1 || p.TPS != 200 || p.TotalLatencyMs != 2500 {
		t.Fatalf("old archive contaminated valid samples: %+v", p)
	}
	data, err := json.Marshal(legacy.Summary())
	if err != nil {
		t.Fatal(err)
	}
	var decoded SummarySnapshot
	if err = json.Unmarshal(data, &decoded); err != nil || decoded.Performance.TPSOutputTokens != 200 {
		t.Fatalf("performance wire format: %v %+v", err, decoded.Performance)
	}
}

func TestUsageTimingsAcrossRebuildAndLegacyImport(t *testing.T) {
	s := NewRequestStatistics()
	now := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for i := range 3 {
		s.Record(t.Context(), coreusage.Record{APIKey: "a", AuthIndex: "x", Model: "m", RequestedAt: now.Add(time.Duration(i) * time.Minute),
			Latency: time.Second, Detail: coreusage.Detail{OutputTokens: 14}})
	}
	before := s.Summary()
	s.mu.Lock()
	s.rebuildLocked()
	s.mu.Unlock()
	rebuilt := s.Summary()
	if rebuilt.Performance != before.Performance || rebuilt.APIs["a"].Models["m"].Performance != before.Performance || rebuilt.Performance.TPSSamples != 3 {
		t.Fatalf("replay changed speed counters: %+v", rebuilt)
	}
	s.SetMemoryRetention(1, 0)
	old := s.Snapshot()
	if old.Archive == nil || len(old.Archive.Rows) != 1 {
		t.Fatal("expected a single compacted hour")
	}
	old.Archive.Rows[0].Timing = performanceTotals{}
	merged, err := s.ImportSnapshot(old)
	if err != nil || merged.Added != 0 || merged.Skipped != 3 || s.Summary().Performance != before.Performance {
		t.Fatalf("reimport without optional timing: %+v %v", merged, err)
	}
	newer := s.Snapshot()
	newer.Archive.Rows[0].Timing.TotalLatencyMs++
	newer.Archive.Rows[0].Timing.TPSDurationMs++
	if _, err = s.ImportSnapshot(newer); err != ErrUsageArchiveOverlap {
		t.Fatalf("contradictory timing not rejected: %v", err)
	}
}

func TestUsageSpeedPartialHourAndOutOfOrderRecords(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	s := NewRequestStatistics()
	for _, row := range []struct {
		min  int
		auth string
	}{{5, "x"}, {15, "x"}, {35, "y"}, {30, "x"}} {
		s.Record(t.Context(), coreusage.Record{APIKey: "a", AuthIndex: row.auth, Model: "one", RequestedAt: now.Add(time.Duration(row.min) * time.Minute),
			Latency: time.Second, Detail: coreusage.Detail{OutputTokens: int64(row.min)}})
	}
	r := TimeRange{From: now.Add(10 * time.Minute), To: now.Add(36 * time.Minute)}
	if p := s.SummaryForRange(r); p.Truncated || p.Performance.TPSSamples != 3 || p.Performance.TPSOutputTokens != 80 {
		t.Fatalf("lost out-of-order row: %+v", p)
	}
	s.SetMemoryRetention(2, 0)
	if p := s.SummaryForRange(r); !p.Truncated || p.Performance.TPSSamples != 2 || p.Performance.TPSOutputTokens != 65 {
		t.Fatalf("edge contributions: %+v", p)
	}
	x, models, _ := s.AuthModelSummariesForRange("x", r)
	y, _, _ := s.AuthModelSummariesForRange("y", r)
	if !x.Truncated || y.Truncated || x.Performance.TPS != 30 || len(models) != 1 || models[0].Performance.TPS != 30 {
		t.Fatalf("partial hour leaked to another credential: %+v %+v", x, y)
	}
}

func TestPerformancePartialFlagsAndArchiveVersion(t *testing.T) {
	start := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	s := NewRequestStatistics()
	for _, row := range []struct {
		min  int
		auth string
	}{{5, "archived"}, {15, "archived"}, {20, "live"}} {
		s.Record(t.Context(), coreusage.Record{APIKey: "a", AuthIndex: row.auth, Model: "m", RequestedAt: start.Add(time.Duration(row.min) * time.Minute), Latency: time.Second, Detail: coreusage.Detail{OutputTokens: 100}})
	}
	s.SetMemoryRetention(1, 0)
	r := TimeRange{From: start.Add(10 * time.Minute), To: start.Add(30 * time.Minute)}
	rows := s.AuthSummariesForQuery(AuthUsageQuery{TimeRange: r})
	if len(rows) != 2 || rows[0].AuthIndex != "archived" || !rows[0].Truncated || rows[0].Performance.TPS != 0 || rows[1].Truncated || rows[1].Performance.TPS != 100 {
		t.Fatalf("credential edge flags: %+v", rows)
	}
	rates := s.ratesAt(RatesQuery{WindowMinutes: 30, SparklineMinutes: 30}, r.To)
	if !rates.SparklineTruncated || rates.Truncated || rates.Performance.TPSSamples != 3 {
		t.Fatalf("minute boundaries: %+v", rates)
	}
	v := s.Meta().Version
	s.sweepMemory(start.Add(usageHourRetention + time.Hour))
	changed := s.Meta().Version
	if changed <= v {
		t.Fatal("archive rollover left a stale cache version")
	}
	s.sweepMemory(start.Add(usageHourRetention + 2*time.Hour))
	if s.Meta().Version != changed {
		t.Fatal("idle cache was invalidated without a rollover")
	}
}
