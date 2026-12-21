package usage

import (
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const astraModel = "gpt-6.3-astra"

func astraCostQuery(t testing.TB) CostQuery {
	t.Helper()
	var price ModelPrice
	if err := json.Unmarshal([]byte(`{
		"input-per-million":8, "output-per-million":40, "cached-input-per-million":0.4,
		"long-context":{"min-input-tokens":272001, "input-per-million":16, "output-per-million":60, "cached-input-per-million":0.8}
	}`), &price); err != nil {
		t.Fatal(err)
	}
	return CostQuery{Bucket: BucketHour, Prices: map[string]ModelPrice{astraModel: price}}
}

func TestCostsLongContextPerRequest(t *testing.T) {
	q := astraCostQuery(t)
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
	// Output, cached tokens and other requests must not push this prompt into the long tier.
	short := TokenStats{InputTokens: 272000, CachedTokens: 270000, OutputTokens: 10000}
	long := TokenStats{InputTokens: 272001, CachedTokens: 270000, OutputTokens: 100}
	const wantShort, wantLong = 524000, 254016
	if got := modelCostMicros(short, q.Prices[astraModel]); got != wantShort {
		t.Errorf("short request = %d, want %d", got, wantShort)
	}
	if got := modelCostMicros(long, q.Prices[astraModel]); got != wantLong {
		t.Errorf("long request = %d, want %d", got, wantLong)
	}
	recordCostTestUsage(s, base, "a", " GPT-6.3-ASTRA ", false, short)
	recordCostTestUsage(s, base.Add(time.Hour+time.Second), "b", "GPT-6.3-ASTRA", true, long)
	got := s.Costs(q)
	if got.Total.AmountMicros != wantShort+wantLong || len(got.ByModel) != 1 || got.ByModel[0].Cost != got.Total ||
		len(got.ByAPI) != 2 || got.ByAPI[0].Cost.AmountMicros != wantShort || got.ByAPI[1].Cost.AmountMicros != wantLong ||
		len(got.Series) != 2 || got.Series[0].Cost.AmountMicros != wantShort || got.Series[1].Cost.AmountMicros != wantLong {
		t.Errorf("total = %d, want %d with per-request API, model and hour costs", got.Total.AmountMicros, wantShort+wantLong)
	}
	_, auth := s.AuthSummariesWithCosts([]string{"auth-a"}, q.Prices)
	if c := auth["auth-a"]; c.AmountMicros != wantShort+wantLong || c.Status != "complete" {
		t.Errorf("credential cost = %+v", c)
	}
	q.TimeRange.From = base.Add(time.Hour + time.Second)
	if edge := s.Costs(q); edge.Total.AmountMicros != wantLong || len(edge.ByAPI) != 1 || edge.ByAPI[0].Cost != edge.Total {
		t.Errorf("partial minute cost = %d, want %d", edge.Total.AmountMicros, wantLong)
	}
}

func TestCostsLongContextRoundOnce(t *testing.T) {
	q := astraCostQuery(t)
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	recordCostTestUsage(s, base, "api", astraModel, false, TokenStats{InputTokens: 1, CachedTokens: 1})
	recordCostTestUsage(s, base.Add(time.Second), "api", astraModel, false, TokenStats{InputTokens: 272001, CachedTokens: 4})
	// 0.4 + 3.2 cached micros round to 4, even across the archive boundary.
	const want = 271997*16 + 4
	for _, limit := range []int{2, 1} {
		s.SetMemoryRetention(limit, 0)
		got := s.Costs(q)
		_, auth := s.AuthSummariesWithCosts([]string{"auth-a"}, q.Prices)
		if got.Total.AmountMicros != want || auth["auth-a"].Money != got.Total ||
			got.ByAPI[0].Cost != got.Total || got.ByModel[0].Cost != got.Total || got.Series[0].Cost != got.Total {
			t.Errorf("limit %d: got %d, want %d", limit, got.Total.AmountMicros, want)
		}
	}
}

func TestCostsLongContextFullHoursUseAggregates(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-3*time.Hour + time.Second)
	for i := range 2 {
		recordCostTestUsage(s, base.Add(time.Duration(i)*time.Hour), "api", astraModel, false, TokenStats{InputTokens: 272001})
	}
	// Clamping to the first and last timestamps must not turn complete hours into detail scans.
	s.mu.Lock()
	s.window.index.byTime = nil
	s.mu.Unlock()
	got := s.Costs(astraCostQuery(t))
	if len(got.Series) != 2 {
		t.Fatalf("got %d buckets", len(got.Series))
	}
	for i, v := range got.Series {
		if v.Requests != 1 || v.Cost.AmountMicros != 272001*16 || v.RoundingAdjustmentMicros != 0 {
			t.Errorf("hour %d: requests=%d micros=%d adjustment=%d", i, v.Requests, v.Cost.AmountMicros, v.RoundingAdjustmentMicros)
		}
	}
}

func TestCostsLongContextCatalog(t *testing.T) {
	short := config.DefaultUsageModelPrices()
	for model, tier := range config.DefaultUsageLongContextPrices() {
		t.Run(model, func(t *testing.T) {
			p := short[model]
			prices := map[string]ModelPrice{model: {InputPerMillion: p.InputPerMillion, CachedInputPerMillion: p.CachedInputPerMillion, OutputPerMillion: p.OutputPerMillion, LongContext: &tier}}
			s := NewRequestStatistics()
			now := time.Now().UTC().Add(-time.Hour)
			for i := range 2 {
				recordCostTestUsage(s, now.Add(time.Duration(i)*time.Second), "api", model, false,
					TokenStats{InputTokens: tier.MinInputTokens - 1, CachedTokens: 1000, OutputTokens: 1000})
			}
			base := 2 * (float64(tier.MinInputTokens-1001)*p.InputPerMillion + 1000*p.CachedInputPerMillion + 1000*p.OutputPerMillion)
			if got := s.Costs(CostQuery{Prices: prices}); got.Total.AmountMicros != int64(base+0.5) || got.Coverage.Estimated {
				t.Fatalf("two short requests = %d, want %.2f before rounding", got.Total.AmountMicros, base)
			}
			recordCostTestUsage(s, now.Add(2*time.Second), "api", model, false,
				TokenStats{InputTokens: tier.MinInputTokens, CachedTokens: 1000, OutputTokens: 1000})
			want := base + float64(tier.MinInputTokens-1000)*tier.InputPerMillion + 1000*tier.CachedInputPerMillion + 1000*tier.OutputPerMillion
			if got := s.Costs(CostQuery{Prices: prices}); got.Total.AmountMicros != int64(want+0.5) || got.Coverage.Estimated {
				t.Fatalf("mixed requests = %d, want %.2f before rounding", got.Total.AmountMicros, want)
			}
		})
	}
}

func TestCostsLongContextArchiveAndOverrides(t *testing.T) {
	q := astraCostQuery(t)
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
	long := TokenStats{InputTokens: 272001, CachedTokens: 270000, OutputTokens: 100}
	short := TokenStats{InputTokens: 170000, OutputTokens: 50}
	for i, tokens := range []TokenStats{long, short, short, long} {
		recordCostTestUsage(s, base.Add(time.Duration(i)*time.Minute), "api", astraModel, false, tokens)
	}
	const want = 2 * (254016 + 170000*8 + 50*40)
	flat := CostQuery{Bucket: BucketHour, Prices: map[string]ModelPrice{astraModel: {InputPerMillion: 2, CachedInputPerMillion: 1, OutputPerMillion: 3}}}
	free := CostQuery{Prices: map[string]ModelPrice{astraModel: {}}}
	check := func(s *RequestStatistics) {
		t.Helper()
		for _, tc := range []struct {
			query  CostQuery
			micros int64
		}{
			{flat, 2 * ((2001+170000)*2 + 270000 + 150*3)}, {free, 0}, {q, want},
		} {
			got := s.Costs(tc.query)
			_, auth := s.AuthSummariesWithCosts([]string{"auth-a"}, tc.query.Prices)
			if got.Total.AmountMicros != tc.micros || got.ByAPI[0].Cost != got.Total || got.ByModel[0].Cost != got.Total ||
				got.Series[0].Cost != got.Total || got.Coverage.Estimated || got.Coverage.CalculatedRequests != 4 ||
				auth["auth-a"].Status != "complete" || auth["auth-a"].Money != got.Total {
				t.Fatalf("cost = %d with auth %+v, want %d", got.Total.AmountMicros, auth["auth-a"], tc.micros)
			}
		}
	}
	check(s)
	for _, limit := range []int{3, 1} {
		s.SetMemoryRetention(limit, 0)
		check(s)
	}
	path := filepath.Join(t.TempDir(), "usage")
	if _, err := PersistRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	check(prepareHistory(t, path))
	s.SetMemoryRetention(1, 1)
	s.sweepMemory(base.Add(usageHourRetention + 48*time.Hour))
	check(s)
	snap := s.Snapshot()
	dst := NewRequestStatistics()
	if _, err := dst.ImportSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	check(dst)
	if res, err := dst.ImportSnapshot(snap); err != nil || res.Skipped != 4 {
		t.Fatalf("duplicate import: %+v, %v", res, err)
	}
	check(dst)
	if n := dst.RemoveAuthIndexes([]string{"auth-a"}); n != 4 || dst.Costs(q).Total.AmountMicros != 0 {
		t.Fatalf("removed %d archived details", n)
	}
}

func TestCostsLongContextLegacyEstimate(t *testing.T) {
	q := astraCostQuery(t)
	base := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
	for _, input := range []int64{100000, 170000} {
		var v archiveValue
		v.First = base
		for i := range 2 {
			v.addDetail(RequestDetail{Timestamp: base.Add(time.Duration(i) * time.Second), Tokens: TokenStats{InputTokens: input}})
		}
		row := archiveRow{archiveSeries: archiveSeries{API: "api", Model: astraModel, Auth: "auth-a"}, archiveValue: v}
		snap := StatisticsSnapshot{Archive: &UsageArchiveSnapshot{Rows: []archiveRow{row}}}
		s := NewRequestStatistics()
		if _, err := s.ImportSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		recordCostTestUsage(s, base.Add(time.Minute), "api", astraModel, false, TokenStats{InputTokens: 272001})
		estimated := input == 170000
		status := "complete"
		if estimated {
			status = "partial"
		}
		got := s.Costs(q)
		_, auth := s.AuthSummariesWithCosts([]string{"auth-a"}, q.Prices)
		if got.Total.AmountMicros != input*2*8+272001*16 || got.Coverage.Estimated != estimated || got.ByModel[0].Estimated != estimated ||
			got.ByAPI[0].Coverage.Estimated != estimated || got.Series[0].Coverage.Estimated != estimated ||
			auth["auth-a"].Status != status || auth["auth-a"].Money != got.Total {
			t.Errorf("legacy input %d: got %d, estimated=%t, auth=%+v", input, got.Total.AmountMicros, got.Coverage.Estimated, auth["auth-a"])
		}
		flat := map[string]ModelPrice{astraModel: {InputPerMillion: 2}}
		_, auth = s.AuthSummariesWithCosts([]string{"auth-a"}, flat)
		if c := auth["auth-a"]; c.Status != "complete" || c.AmountMicros != (2*input+272001)*2 {
			t.Errorf("legacy flat cost: %+v", c)
		}
		s.SetMemoryRetention(1, 1)
		s.sweepMemory(base.Add(48 * time.Hour))
		dst := NewRequestStatistics()
		if _, err := dst.ImportSnapshot(s.Snapshot()); err != nil {
			t.Fatal(err)
		}
		again := dst.Costs(q)
		again.AsOf = got.AsOf
		if !reflect.DeepEqual(got, again) {
			t.Errorf("legacy estimate changed after merging new archive data: %d -> %d", got.Total.AmountMicros, again.Total.AmountMicros)
		}
	}
}

func TestCostsLongContextArchiveValidation(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	var row archiveRow
	row.API, row.Model, row.First = "api", astraModel, base
	row.addDetail(RequestDetail{Timestamp: base, Tokens: TokenStats{InputTokens: 272001, CachedTokens: 1, OutputTokens: 2}})
	for _, invalid := range []string{
		`[{"tier":0,"non_cached_input":1}]`,
		`[{"tier":1,"non_cached_input":-1}]`,
		`[{"tier":1,"non_cached_input":272001}]`,
		`[{"tier":1,"non_cached_input":272000,"cached_input":2}]`,
		`[{"tier":1,"non_cached_input":272000,"cached_input":1,"output":3}]`,
		`[{"tier":1,"non_cached_input":1}]`,
		`[{"tier":1,"output":2}]`,
		`[{"tier":2,"non_cached_input":1},{"tier":2,"non_cached_input":1}]`,
		`[{"tier":2,"non_cached_input":150000},{"tier":4,"non_cached_input":150000}]`,
		`[{"tier":9,"non_cached_input":1}]`,
	} {
		bad := row
		if err := json.Unmarshal([]byte(`{"billing":`+invalid+`}`), &bad); err != nil {
			t.Fatal(err)
		}
		dst := NewRequestStatistics()
		_, err := dst.ImportSnapshot(StatisticsSnapshot{Archive: &UsageArchiveSnapshot{Rows: []archiveRow{bad}}})
		if err == nil || dst.Meta().TotalRequests != 0 {
			t.Errorf("accepted invalid tier %s", invalid)
		}
	}
}

func TestCostsLongContextArchiveSnapshotIsolation(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(1, 0)
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for i := range 2 {
		recordCostTestUsage(s, base.Add(time.Duration(i)*time.Minute), "api", astraModel, false, TokenStats{InputTokens: 272001})
	}
	first := s.Snapshot()
	before, err := json.Marshal(first.Archive)
	if err != nil {
		t.Fatal(err)
	}
	recordCostTestUsage(s, base.Add(2*time.Minute), "api", astraModel, false, TokenStats{InputTokens: 272001})
	after, err := json.Marshal(first.Archive)
	if err != nil || string(before) != string(after) {
		t.Fatal("captured archive changed during another eviction")
	}
	q := astraCostQuery(t)
	for range 3 {
		_, auth := s.AuthSummariesWithCosts([]string{"auth-a"}, q.Prices)
		if auth["auth-a"].AmountMicros != 3*272001*16 {
			t.Fatalf("credential cost = %d", auth["auth-a"].AmountMicros)
		}
	}
	dst := NewRequestStatistics()
	for range 2 {
		var snap StatisticsSnapshot
		if err := json.Unmarshal(before, &snap.Archive); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.ImportSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		if dst.Costs(q).Total.AmountMicros != 272001*16 {
			t.Fatal("archive changed after JSON round trip")
		}
	}
}

func TestCostsLongContextConcurrentEviction(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(8, 0)
	q := astraCostQuery(t)
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	const micros = 272001*16 + 60
	record := func(i int) {
		recordCostTestUsage(s, base.Add(time.Duration(i)*time.Millisecond), "api", astraModel, false, TokenStats{InputTokens: 272001, OutputTokens: 1})
	}
	for i := range 10 {
		record(i)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 10; i < 500; i++ {
			record(i)
		}
	})
	for range 2 {
		wg.Go(func() {
			for range 100 {
				summaries, auth := s.AuthSummariesWithCosts([]string{"auth-a"}, q.Prices)
				if len(summaries) != 1 || auth["auth-a"].AmountMicros != summaries[0].TotalRequests*micros {
					t.Error("credential total changed during read")
					return
				}
				if got := s.Costs(q); got.Total.AmountMicros != got.Coverage.TotalRequests*micros {
					t.Error("inconsistent merged cost")
					return
				}
				snap := s.Snapshot()
				if _, err := json.Marshal(snap.Archive); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := s.Costs(q); got.Total.AmountMicros != 500*micros {
		t.Errorf("final cost = %d", got.Total.AmountMicros)
	}
}

func TestCostsLongContextInvalidPricesAndOverflow(t *testing.T) {
	q := astraCostQuery(t)
	s := NewRequestStatistics()
	recordCostTestUsage(s, time.Now().UTC(), "api", astraModel, false, TokenStats{InputTokens: 272001})
	p := q.Prices[astraModel]
	for _, invalid := range []float64{-1, math.NaN(), math.Inf(1)} {
		p.LongContext.CachedInputPerMillion = invalid
		if got := s.Costs(q); len(got.UnpricedModels) != 1 || got.Total.AmountMicros != 0 {
			t.Fatal("accepted invalid long rate")
		}
	}
	p.LongContext.CachedInputPerMillion = 0
	p.LongContext.InputPerMillion = math.MaxFloat64
	if got := s.Costs(q); got.Total.AmountMicros != math.MaxInt64 {
		t.Fatal("long cost overflowed")
	}
	p.LongContext.MinInputTokens = 0
	if got := s.Costs(q); len(got.UnpricedModels) != 1 {
		t.Fatal("accepted missing threshold")
	}
}

func BenchmarkCostsLongContext(b *testing.B) {
	for _, rows := range []int{1_000, 20_000} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			q := astraCostQuery(b)
			s := NewRequestStatistics()
			s.SetMemoryRetention(rows/2, 0)
			base := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
			for i := range rows {
				recordCostTestUsage(s, base.Add(time.Duration(i%2)*time.Hour+time.Duration(i)*time.Microsecond), "api", astraModel, false,
					TokenStats{InputTokens: 272000 + int64(i%2), CachedTokens: 270000, OutputTokens: 100})
			}
			want := int64(rows/2) * (128000 + 254016)
			if s.Costs(q).Total.AmountMicros != want {
				b.Fatal("fixture cost")
			}
			b.Run("report", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if s.Costs(q).Total.AmountMicros != want {
						b.Fatal("report cost")
					}
				}
			})
			b.Run("credential", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_, costs := s.AuthSummariesWithCosts([]string{"auth-a"}, q.Prices)
					if costs["auth-a"].AmountMicros != want {
						b.Fatal("credential cost")
					}
				}
			})
		})
	}
}

func BenchmarkLongContextArchiveAdd(b *testing.B) {
	for _, tc := range []struct {
		name, model string
		input       int64
	}{
		{"flat", "unlisted", 272001}, {"standard", astraModel, 272000}, {"long", astraModel, 272001},
	} {
		b.Run(tc.name, func(b *testing.B) {
			now := time.Now().UTC()
			d := RequestDetail{Timestamp: now, AuthIndex: "auth", Tokens: TokenStats{InputTokens: tc.input, CachedTokens: 100, OutputTokens: 20}}
			a := newUsageArchive()
			a.add("api", tc.model, d, now)
			b.ReportAllocs()
			for b.Loop() {
				a.add("api", tc.model, d, now)
			}
		})
	}
}

func TestCostsLongContextCredentialRemoval(t *testing.T) {
	q := astraCostQuery(t)
	s := NewRequestStatistics()
	s.SetMemoryRetention(2, 0)
	base := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	for i, item := range []struct {
		api, auth string
		input     int64
	}{
		{"a", "old", 272001}, {"b", "keep", 272001},
		{"b", "old", 272001}, {"b", "keep", 272000},
	} {
		s.recordPreparedBatch([]preparedUsageRecord{{apiName: item.api, modelName: astraModel, detail: RequestDetail{
			AuthIndex: item.auth, EffectiveServiceTier: "default", Timestamp: base.Add(time.Duration(i) * time.Second), Tokens: normaliseTokenStats(TokenStats{InputTokens: item.input}),
		}}})
	}
	const long, short = 272001 * 16, 272000 * 8
	_, costs := s.AuthSummariesWithCosts([]string{"old", "keep"}, q.Prices)
	if costs["old"].AmountMicros != 2*long || costs["keep"].AmountMicros != long+short {
		t.Fatalf("mixed credentials: %+v", costs)
	}
	if n := s.RemoveAuthIndexes([]string{"old"}); n != 2 {
		t.Fatalf("removed %d records", n)
	}
	got := s.Costs(q)
	if got.Total.AmountMicros != long+short || len(got.ByAPI) != 1 || got.ByAPI[0].API != "b" || got.ByAPI[0].Cost != got.Total ||
		got.ByModel[0].Cost != got.Total || got.Series[0].Cost != got.Total || got.Coverage.Estimated {
		t.Fatalf("remaining cost = %d, want %d", got.Total.AmountMicros, long+short)
	}
	for _, b := range s.window.timeline.days {
		if b.billing != nil {
			t.Fatal("empty live tier retained after deletion")
		}
	}
}

func TestCostsLongContextArchivedShortOnly(t *testing.T) {
	q := astraCostQuery(t)
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)
	for i := range 3 {
		recordCostTestUsage(s, base.Add(time.Duration(i)*time.Second), "api", astraModel, false, TokenStats{InputTokens: 200000, CachedTokens: 100000})
	}
	s.SetMemoryRetention(1, 1)
	snap := s.Snapshot()
	if s.DetailCount() != 0 || snap.Archive == nil || len(snap.Archive.Rows) != 1 {
		t.Fatal("expected a single archived cell")
	}
	dst := NewRequestStatistics()
	if _, err := dst.ImportSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	got := dst.Costs(q)
	_, auth := dst.AuthSummariesWithCosts([]string{"auth-a"}, q.Prices)
	if got.Total.AmountMicros != 3*840000 || got.Coverage.Estimated || auth["auth-a"].Status != "complete" || auth["auth-a"].Money != got.Total {
		t.Fatalf("short-only archive: %d estimated=%t", got.Total.AmountMicros, got.Coverage.Estimated)
	}
}
