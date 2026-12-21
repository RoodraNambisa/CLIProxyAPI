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
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestBillingImportDistinguishesOutboundTiers(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for _, tier := range []string{"priority", "ultrafast"} {
		s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: base, EffectiveServiceTier: tier, Detail: coreusage.Detail{InputTokens: 20}})
	}
	snap := s.Snapshot()
	dst := NewRequestStatistics()
	for pass := range 2 {
		_, err := dst.ImportSnapshot(snap)
		if err != nil || dst.Meta().TotalRequests != 2 {
			t.Fatalf("import %d kept %d requests, want 2, err=%v", pass, dst.Meta().TotalRequests, err)
		}
	}
}

func TestBillingArchiveRetainsDistinctOutboundEvidence(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)
	archive := func(tier string) []byte {
		s := NewRequestStatistics()
		s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: base, EffectiveServiceTier: tier, Detail: coreusage.Detail{InputTokens: 272001}})
		s.SetMemoryRetention(1, 1)
		data, err := json.Marshal(s.Snapshot().Archive)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	if string(archive("priority")) == string(archive("ultrafast")) {
		t.Fatal("eviction discarded the outgoing service tier")
	}
}

func billingTestPrice() ModelPrice {
	// Use distinct synthetic rates so a mixed tier charges each component exactly once.
	rates := func(f float64) config.UsageModelPrice {
		return config.UsageModelPrice{InputPerMillion: 2 * f, OutputPerMillion: 10 * f, CachedInputPerMillion: f}
	}
	long := func(f float64) *config.UsageLongContextPrice {
		return &config.UsageLongContextPrice{MinInputTokens: 272001, UsageModelPrice: rates(f)}
	}
	return ModelPrice{InputPerMillion: 2, OutputPerMillion: 10, CachedInputPerMillion: 1, LongContext: long(2),
		Fast:      &config.UsageAcceleratedPrice{UsageModelPrice: rates(3), LongContext: long(4)},
		Ultrafast: &config.UsageAcceleratedPrice{UsageModelPrice: rates(5), LongContext: long(6)}}
}

func billingSwitches(long, accelerated bool) BillingOptions {
	return BillingOptions{Resolve: func(string) (bool, bool) { return long, accelerated }}
}

func TestBillingOutboundTierOnly(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for _, tc := range []struct {
		outgoing  string
		factor    int64
		estimated bool
	}{
		{"priority", 3, false}, {" FAST ", 3, false}, {"UltraFast", 5, false}, {"standard", 1, false},
		{"default", 1, false}, {"flex", 1, false}, {"auto", 1, false}, {"", 1, true},
	} {
		t.Run(tc.outgoing, func(t *testing.T) {
			s := NewRequestStatistics()
			s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: base,
				EffectiveServiceTier: tc.outgoing, RequestServiceTier: "ultrafast", ResponseServiceTier: "priority",
				Detail: coreusage.Detail{InputTokens: 100, CachedTokens: 40, OutputTokens: 6}})
			q := CostQuery{Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: billingSwitches(true, true)}
			got := s.Costs(q)
			_, costs := s.AuthSummariesWithBilling([]string{"one"}, q.Prices, q.Billing)
			if got.Total.AmountMicros != 220*tc.factor || got.Coverage.Estimated != tc.estimated || costs["one"].Money != got.Total || (costs["one"].Status == "partial") != tc.estimated {
				t.Errorf("micros=%d estimated=%t status=%q", got.Total.AmountMicros, got.Coverage.Estimated, costs["one"].Status)
			}
		})
	}
}

func TestBillingMixedCredentialRepricing(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-4 * time.Hour)
	for i, tc := range []struct {
		api, auth, tier string
		hour            int
	}{
		{"api-a", "one", "priority", 0}, {"api-a", "two", "ultrafast", 0},
		{"api-a", "one", "ultrafast", 1}, {"api-b", "two", "priority", 1},
		{"api-b", "one", "default", 1}, {"api-a", "two", "standard", 1},
	} {
		s.Record(nil, coreusage.Record{RequestedAt: base.Add(time.Duration(tc.hour)*time.Hour + time.Duration(i+1)*time.Second),
			APIKey: tc.api, Model: astraModel, AuthIndex: tc.auth, EffectiveServiceTier: tc.tier, Detail: coreusage.Detail{InputTokens: 272001, CachedTokens: 270000, OutputTokens: 100}})
	}
	const unit = 275002
	q := CostQuery{Bucket: BucketHour, Prices: map[string]ModelPrice{astraModel: billingTestPrice()}}
	check := func(s *RequestStatistics) {
		t.Helper()
		for _, tc := range []struct {
			one, two [2]bool
			factor   [6]int64
		}{
			{[2]bool{false, true}, [2]bool{true, false}, [6]int64{3, 2, 5, 2, 1, 2}},
			{[2]bool{true, true}, [2]bool{false, false}, [6]int64{4, 1, 6, 1, 2, 1}},
			{[2]bool{false, false}, [2]bool{true, true}, [6]int64{1, 6, 1, 4, 1, 2}},
		} {
			calls := map[string]int{}
			q.Billing = BillingOptions{Resolve: func(id string) (bool, bool) {
				if !s.mu.TryLock() {
					t.Fatal("resolver ran under statistics lock")
				}
				s.mu.Unlock()
				calls[id]++
				flags := tc.one
				if id == "two" {
					flags = tc.two
				}
				return flags[0], flags[1]
			}}
			f := tc.factor
			got := s.Costs(q)
			if !reflect.DeepEqual(calls, map[string]int{"one": 1, "two": 1}) {
				t.Errorf("resolver calls = %v", calls)
			}
			if got.Total.AmountMicros != unit*(f[0]+f[1]+f[2]+f[3]+f[4]+f[5]) || got.ByModel[0].Cost != got.Total ||
				got.ByAPI[0].Cost.AmountMicros != unit*(f[0]+f[1]+f[2]+f[5]) || got.ByAPI[1].Cost.AmountMicros != unit*(f[3]+f[4]) ||
				got.Series[0].Cost.AmountMicros != unit*(f[0]+f[1]) || got.Series[1].Cost.AmountMicros != unit*(f[2]+f[3]+f[4]+f[5]) || got.Coverage.Estimated {
				t.Errorf("wrong mixed breakdown: total=%d, estimated=%t", got.Total.AmountMicros, got.Coverage.Estimated)
			}
			_, costs := s.AuthSummariesWithBilling([]string{"one", "two"}, q.Prices, q.Billing)
			if costs["one"].AmountMicros != unit*(f[0]+f[2]+f[4]) || costs["two"].AmountMicros != unit*(f[1]+f[3]+f[5]) ||
				costs["one"].Status != "complete" || costs["two"].Status != "complete" {
				t.Error("credential breakdown mismatch")
			}
		}
		q.Billing = BillingOptions{}
		_, costs := s.AuthSummariesWithCosts([]string{"one", "two"}, q.Prices)
		if s.Costs(q).Total.AmountMicros != 12*unit || costs["one"].AmountMicros != 6*unit {
			t.Error("default billing changed")
		}
	}
	check(s)
	s.SetMemoryRetention(2, 0)
	check(s)
	path := filepath.Join(t.TempDir(), "usage")
	if _, err := PersistRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	check(prepareHistory(t, path))
	s.SetMemoryRetention(1, 1)
	s.sweepMemory(base.Add(48 * time.Hour))
	dst := NewRequestStatistics()
	for range 2 {
		if _, err := dst.ImportSnapshot(s.Snapshot()); err != nil {
			t.Fatal(err)
		}
		check(dst)
	}
}

func TestBillingUnsupportedAndFixedRates(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)
	s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: base,
		EffectiveServiceTier: "priority", Detail: coreusage.Detail{InputTokens: 272001, CachedTokens: 270000, OutputTokens: 100}})
	const unit = 275002
	incomplete := billingTestPrice()
	incomplete.Fast.LongContext = nil
	unavailable := billingTestPrice()
	unavailable.Fast = nil
	invalid := billingTestPrice()
	invalid.Fast.LongContext.OutputPerMillion = math.Inf(1)
	flat := ModelPrice{InputPerMillion: 2, CachedInputPerMillion: 1, OutputPerMillion: 10}
	standard := flat
	standard.Standard = true
	for _, limit := range []int{0, 1} {
		s.SetMemoryRetention(1, limit)
		for _, tc := range []struct {
			price             ModelPrice
			long, accelerated bool
			factor            int64
			estimated         bool
		}{
			{incomplete, true, true, 2, true}, {incomplete, false, true, 3, false},
			{unavailable, true, true, 2, true}, {unavailable, false, true, 1, true},
			{unavailable, true, false, 2, false}, {invalid, true, true, 2, true},
			{flat, true, true, 1, false}, {ModelPrice{}, true, true, 0, false},
			{standard, true, true, 1, true}, {standard, false, false, 1, false},
		} {
			q := CostQuery{Prices: map[string]ModelPrice{astraModel: tc.price}, Billing: billingSwitches(tc.long, tc.accelerated)}
			got := s.Costs(q)
			_, auth := s.AuthSummariesWithBilling([]string{"one"}, q.Prices, q.Billing)
			if got.Total.AmountMicros != tc.factor*unit || got.Coverage.Estimated != tc.estimated || got.ByModel[0].Estimated != tc.estimated ||
				got.ByAPI[0].Coverage.Estimated != tc.estimated || got.Series[0].Coverage.Estimated != tc.estimated ||
				got.Coverage.CalculatedRequests != 1 || auth["one"].Money != got.Total || (auth["one"].Status == "partial") != tc.estimated {
				t.Fatalf("cost=%d, estimated=%t, status=%s, want %d estimated=%t", got.Total.AmountMicros, got.Coverage.Estimated, auth["one"].Status, tc.factor*unit, tc.estimated)
			}
		}
	}
}

func TestBillingLegacyAndKnownCells(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Hour).Add(-4 * time.Hour)
	row := archiveRow{archiveSeries: archiveSeries{API: "api", Model: astraModel, Auth: "one"}, archiveValue: archiveValue{First: base}}
	for i := range 2 {
		row.addDetail(RequestDetail{Timestamp: base.Add(time.Duration(i) * time.Second), Tokens: TokenStats{InputTokens: 150000}})
	}
	snap := StatisticsSnapshot{Archive: &UsageArchiveSnapshot{Rows: []archiveRow{row}}}
	s := NewRequestStatistics()
	for range 2 {
		if _, err := s.ImportSnapshot(snap); err != nil {
			t.Fatal(err)
		}
	}
	for i, tier := range []string{"fast", "ultrafast", "default"} {
		s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: base.Add(time.Duration(i+2) * time.Minute),
			EffectiveServiceTier: tier, Detail: coreusage.Detail{InputTokens: 272001}})
	}
	check := func(s *RequestStatistics) {
		t.Helper()
		for _, tc := range []struct {
			long, acc bool
			factor    int64
		}{
			{true, true, 4 + 6 + 2}, {false, true, 3 + 5 + 1}, {true, false, 2 + 2 + 2}, {false, false, 3},
		} {
			q := CostQuery{Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: billingSwitches(tc.long, tc.acc)}
			got := s.Costs(q)
			_, auth := s.AuthSummariesWithBilling([]string{"one"}, q.Prices, q.Billing)
			if got.Total.AmountMicros != 600000+tc.factor*544002 || got.Coverage.Estimated != (tc.long || tc.acc) || auth["one"].Money != got.Total ||
				(auth["one"].Status == "partial") != (tc.long || tc.acc) {
				t.Errorf("legacy switches %+v total=%d estimated=%t", tc, got.Total.AmountMicros, got.Coverage.Estimated)
			}
		}
	}
	check(s)
	s.SetMemoryRetention(1, 1)
	s.sweepMemory(base.Add(usageHourRetention + 48*time.Hour))
	check(s)
	path := filepath.Join(t.TempDir(), "billing")
	if _, err := PersistRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	check(prepareHistory(t, path))
}

func TestBillingPartialMinuteAndRoundOnce(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	s := NewRequestStatistics()
	p := billingTestPrice()
	p.CachedInputPerMillion = .2
	p.Fast.CachedInputPerMillion = .2
	p.Ultrafast.CachedInputPerMillion = .2
	q := CostQuery{Prices: map[string]ModelPrice{astraModel: p}, Billing: billingSwitches(true, true)}
	for i, tier := range []string{"default", "priority", "ultrafast", "fast"} {
		s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: base.Add(time.Duration(i) * time.Second),
			EffectiveServiceTier: tier, Detail: coreusage.Detail{InputTokens: 2, CachedTokens: 1}})
	}
	q.TimeRange = TimeRange{From: base.Add(time.Second), To: base.Add(3 * time.Second)}
	if got := s.Costs(q); got.Total.AmountMicros != 16 || got.Coverage.TotalRequests != 2 || got.Series[0].Cost != got.Total {
		t.Errorf("partial minute = %d", got.Total.AmountMicros)
	}
	q.TimeRange = TimeRange{}
	for _, limit := range []int{4, 2, 1} {
		s.SetMemoryRetention(limit, 0)
		got := s.Costs(q)
		_, auth := s.AuthSummariesWithBilling([]string{"one"}, q.Prices, q.Billing)
		if got.Total.AmountMicros != 25 || got.Total != auth["one"].Money || got.ByAPI[0].Cost != got.Total || got.ByModel[0].Cost != got.Total {
			t.Fatalf("combined tiers got %d, want 25", got.Total.AmountMicros)
		}
	}
}

func TestBillingConcurrentSwitches(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(8, 0)
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	prices := map[string]ModelPrice{astraModel: billingTestPrice()}
	record := func(i int) {
		s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: base.Add(time.Duration(i) * time.Millisecond),
			EffectiveServiceTier: "ultrafast", Detail: coreusage.Detail{InputTokens: 272001}})
	}
	for i := range 10 {
		record(i)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 10; i < 300; i++ {
			record(i)
		}
	})
	for i, factor := range []int64{1, 2, 5, 6} {
		wg.Go(func() {
			q := CostQuery{Prices: prices, Billing: billingSwitches(i&1 != 0, i&2 != 0)}
			for range 40 {
				got := s.Costs(q)
				page, charges := s.AuthSummariesWithBilling([]string{"one"}, q.Prices, q.Billing)
				if got.Total.AmountMicros != got.Coverage.TotalRequests*544002*factor || charges["one"].AmountMicros != page[0].TotalRequests*544002*factor {
					t.Error("inconsistent concurrent billing")
					return
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkBillingSwitches(b *testing.B) {
	for _, n := range []int{1000, 20000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			s := NewRequestStatistics()
			s.SetMemoryRetention(n/2, 0)
			base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
			for i := range n {
				s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: []string{"one", "two"}[i%2], RequestedAt: base.Add(time.Duration(i) * time.Microsecond),
					EffectiveServiceTier: []string{"ultrafast", "fast"}[i%2], Detail: coreusage.Detail{InputTokens: 272001}})
			}
			q := CostQuery{Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: BillingOptions{Resolve: func(id string) (bool, bool) { return id == "one", true }}}
			b.Run("report", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if s.Costs(q).Total.AmountMicros != int64(n/2)*544002*9 {
						b.Fatal("incorrect report")
					}
				}
			})
			b.Run("credential", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_, costs := s.AuthSummariesWithBilling([]string{"one"}, q.Prices, q.Billing)
					if costs["one"].AmountMicros != int64(n/2)*544002*6 {
						b.Fatal("incorrect page")
					}
				}
			})
		})
	}
}

func TestBillingMissingTierIsolation(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	s := NewRequestStatistics()
	q := CostQuery{Bucket: BucketHour, Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: billingSwitches(true, true)}
	for i, auth := range []string{"legacy", "legacy", "explicit", "omitted"} {
		r := coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: auth, RequestedAt: base.Add(time.Duration(i) * time.Second),
			RequestServiceTier: "ultrafast", ResponseServiceTier: "priority", Detail: coreusage.Detail{InputTokens: 100}}
		switch auth {
		case "explicit":
			r.EffectiveServiceTier = "default"
		case "omitted":
			r.ServiceTierSource = "credential"
		}
		s.Record(nil, r)
	}
	check := func(s *RequestStatistics) {
		t.Helper()
		got := s.Costs(q)
		_, costs := s.AuthSummariesWithBilling([]string{"legacy", "explicit", "omitted"}, q.Prices, q.Billing)
		if !got.Coverage.Estimated || got.Total.AmountMicros != 800 || costs["legacy"].Status != "partial" || costs["explicit"].Status != "complete" || costs["omitted"].Status != "complete" {
			t.Fatal("missing service tier leaked across credentials")
		}
	}
	check(s)
	s.SetMemoryRetention(3, 0)
	check(s)
	// Missing short-tier evidence needs a marker only. Its charge is fully
	// represented by the original Standard bases.
	for _, row := range s.Snapshot().Archive.Rows {
		for _, part := range row.Billing {
			if part.Tier == unknownTier && part.billingBases != (billingBases{}) {
				t.Error("duplicated ordinary short bases for an estimate-only marker")
			}
		}
	}
	if n := s.RemoveAuthIndexes([]string{"legacy"}); n != 2 {
		t.Fatalf("removed %d rows", n)
	}
	if got := s.Costs(q); got.Coverage.Estimated || got.Total.AmountMicros != 400 {
		t.Error("estimate persisted after removing its last contributing credential")
	}
}

func TestBillingRepricingAfterDiskRoundTrip(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(1, 0)
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for i, tier := range []string{"default", "priority", "ultrafast", ""} {
		s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "id", RequestedAt: base.Add(time.Duration(i) * time.Second),
			EffectiveServiceTier: tier, Detail: coreusage.Detail{InputTokens: 120000}})
	}
	path := filepath.Join(t.TempDir(), "history")
	if _, err := PersistRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	dst := prepareHistory(t, path)
	q := CostQuery{Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: billingSwitches(true, true)}
	got := dst.Costs(q)
	if got.Total.AmountMicros != 240000*(1+3+5+1) || !got.Coverage.Estimated {
		t.Errorf("disk cost %d estimated=%t", got.Total.AmountMicros, got.Coverage.Estimated)
	}
	q.Billing = BillingOptions{}
	if v := dst.Costs(q); v.Coverage.Estimated || v.Total.AmountMicros != 4*240000 {
		t.Errorf("disk Standard cost %d estimated=%t", v.Total.AmountMicros, v.Coverage.Estimated)
	}
}

func TestBillingLongRequestWithoutStandardLongRate(t *testing.T) {
	s := NewRequestStatistics()
	s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: time.Now().UTC().Add(-48 * time.Hour),
		EffectiveServiceTier: "priority", Detail: coreusage.Detail{InputTokens: 272001}})
	price := billingTestPrice()
	price.LongContext = nil
	missing := billingTestPrice()
	missing.LongContext, missing.Fast.LongContext = nil, nil
	mismatch := billingTestPrice()
	mismatch.LongContext = nil
	mismatch.Fast.LongContext.MinInputTokens++
	for _, archived := range []bool{false, true} {
		if archived {
			s.SetMemoryRetention(1, 1)
		}
		for _, tc := range []struct {
			price             ModelPrice
			long, accelerated bool
			factor            int64
			estimated         bool
		}{
			{missing, true, true, 1, true},
			{missing, true, false, 1, true},
			{missing, false, true, 3, false},
			{price, true, true, 4, false},
			{mismatch, true, true, 1, true},
		} {
			q := CostQuery{Prices: map[string]ModelPrice{astraModel: tc.price}, Billing: billingSwitches(tc.long, tc.accelerated)}
			got := s.Costs(q)
			_, auth := s.AuthSummariesWithBilling([]string{"one"}, q.Prices, q.Billing)
			want := tc.factor * 544002
			if got.Total.AmountMicros != want || got.Coverage.Estimated != tc.estimated || got.ByModel[0].Estimated != tc.estimated ||
				got.ByAPI[0].Coverage.Estimated != tc.estimated || got.Series[0].Coverage.Estimated != tc.estimated ||
				auth["one"].Money != got.Total || (auth["one"].Status == "partial") != tc.estimated {
				t.Errorf("archived=%v long=%v accelerated=%v: got %d estimated=%v status=%s, want %d estimated=%v",
					archived, tc.long, tc.accelerated, got.Total.AmountMicros, got.Coverage.Estimated, auth["one"].Status, want, tc.estimated)
			}
		}
	}
}

func TestBillingImportPreservesOmittedAndUnknownOutboundTier(t *testing.T) {
	q := CostQuery{Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: billingSwitches(true, true)}
	for _, tc := range []struct{ source, tier string }{{"", ""}, {"credential", "future"}} {
		s := NewRequestStatistics()
		r := coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: time.Now().UTC().Add(-time.Hour),
			RequestServiceTier: "ultrafast", ResponseServiceTier: "priority", ServiceTierSource: "credential", Detail: coreusage.Detail{InputTokens: 100}}
		s.Record(nil, r)
		r.ServiceTierSource, r.EffectiveServiceTier = tc.source, tc.tier
		s.Record(nil, r)
		snap := s.Snapshot()
		dst := NewRequestStatistics()
		for pass := range 2 {
			res, err := dst.ImportSnapshot(snap)
			got := dst.Costs(q)
			if err != nil || got.Coverage.TotalRequests != 2 || got.Total.AmountMicros != 400 || !got.Coverage.Estimated {
				t.Fatalf("tier %q pass %d: result=%+v err=%v, got %d estimated=%v, want 400 estimated=true", tc.tier, pass, res, err, got.Total.AmountMicros, got.Coverage.Estimated)
			}
		}
	}
}

func TestBillingMissingLongRateOnLegacyReimport(t *testing.T) {
	at := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	row := archiveRow{archiveSeries: archiveSeries{API: "api", Model: astraModel, Auth: "one"}, archiveValue: archiveValue{First: at}}
	row.addDetail(RequestDetail{Timestamp: at, Tokens: TokenStats{InputTokens: 272001}})
	snap := StatisticsSnapshot{Archive: &UsageArchiveSnapshot{Rows: []archiveRow{row}}}
	s := NewRequestStatistics()
	for range 2 {
		if _, err := s.ImportSnapshot(snap); err != nil {
			t.Fatal(err)
		}
	}
	price := billingTestPrice()
	price.LongContext = nil
	q := CostQuery{Prices: map[string]ModelPrice{astraModel: price}}
	got := s.Costs(q)
	_, auth := s.AuthSummariesWithCosts([]string{"one"}, q.Prices)
	if got.Total.AmountMicros != 544002 || !got.Coverage.Estimated || auth["one"].Status != "partial" {
		t.Fatalf("legacy cost %d estimated=%v, status=%s", got.Total.AmountMicros, got.Coverage.Estimated, auth["one"].Status)
	}
}

func TestBillingReimportAcrossTiedEviction(t *testing.T) {
	src := NewRequestStatistics()
	src.SetMemoryRetention(1, 0)
	at := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for _, tier := range []string{"priority", "ultrafast"} {
		src.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: "one", RequestedAt: at,
			EffectiveServiceTier: tier, Detail: coreusage.Detail{InputTokens: 272001}})
	}
	q := CostQuery{Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: billingSwitches(true, true)}
	snap := src.Snapshot()
	dst := NewRequestStatistics()
	if _, err := dst.ImportSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if res, err := dst.ImportSnapshot(snap); err != nil || res.Skipped != 2 || res.Added != 0 {
		t.Errorf("repeat import of the same archive and live tier: %+v, %v", res, err)
	}
	// A different live tier at the same time is still an ambiguous overlap.
	snap.APIs["api"].Models[astraModel].Details[0].EffectiveServiceTier = "default"
	if _, err := dst.ImportSnapshot(snap); err != ErrUsageArchiveOverlap {
		t.Errorf("ambiguous overlap returned %v", err)
	}
	if got := dst.Costs(q); got.Total.AmountMicros != 10*544002 || got.Coverage.TotalRequests != 2 || got.Coverage.Estimated {
		t.Fatalf("reimport changed the charge: %d for %d requests", got.Total.AmountMicros, got.Coverage.TotalRequests)
	}
}

func TestBillingWindowReleasesSparseMaps(t *testing.T) {
	s := NewRequestStatistics()
	at := time.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	for i := range 1024 {
		s.Record(nil, coreusage.Record{APIKey: "api", Model: astraModel, AuthIndex: fmt.Sprint(i), RequestedAt: at.Add(time.Duration(i) * time.Microsecond),
			EffectiveServiceTier: []string{"priority", ""}[i%2], Detail: coreusage.Detail{InputTokens: 100}})
	}
	var before [3]struct {
		billing billingBuckets
		missing map[archiveSeries]uint32
	}
	for i, b := range s.window.timeline.bucketsAtLocked(at) {
		before[i].billing, before[i].missing = b.billing, b.missingTier
	}
	s.SetMemoryRetention(2, 0)
	for i, b := range s.window.timeline.bucketsAtLocked(at) {
		if len(b.billing) != 1 || len(b.missingTier) != 1 {
			t.Fatalf("bucket %d retained %d known and %d missing tiers", i, len(b.billing), len(b.missingTier))
		}
		// Check map replacement directly, independent of GC scheduling.
		if reflect.ValueOf(before[i].billing) == reflect.ValueOf(b.billing) || reflect.ValueOf(before[i].missing) == reflect.ValueOf(b.missingTier) {
			t.Errorf("bucket %d kept its peak billing maps after shrink", i)
		}
	}
	q := CostQuery{Prices: map[string]ModelPrice{astraModel: billingTestPrice()}, Billing: billingSwitches(true, true)}
	if got := s.Costs(q); got.Total.AmountMicros != 512*(600+200) || !got.Coverage.Estimated {
		t.Fatalf("cost after shrink %d estimated=%v", got.Total.AmountMicros, got.Coverage.Estimated)
	}
}
