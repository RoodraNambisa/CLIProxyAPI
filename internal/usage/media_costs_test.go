package usage

import (
	"encoding/json"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func mediaPriceFixture() map[string]ModelPrice {
	out := map[string]ModelPrice{}
	for id, price := range config.DefaultUsageMediaPrices() {
		out[id] = ModelPrice{Media: &price}
	}
	return out
}

func TestMediaCostEvidence(t *testing.T) {
	prices := mediaPriceFixture()
	rt := "gpt-realtime-2.1"
	live := "gpt-live-1.2"
	const image = "gpt-image-2.6-flare"
	voice := func(seconds float64, project bool) *core.MediaUsage {
		return &core.MediaUsage{Kind: "live", Status: "reported", Seconds: seconds, Project: project}
	}
	tokens := TokenStats{InputTokens: 128, OutputTokens: 28, TotalTokens: 156, ModalityTokens: &core.ModalityTokens{
		TextInputTokens: new(int64(128)), TextOutputTokens: new(int64(9)), AudioOutputTokens: new(int64(19))}}
	mixed := TokenStats{InputTokens: 30, CachedTokens: 12, OutputTokens: 10, TotalTokens: 40, ModalityTokens: &core.ModalityTokens{
		TextInputTokens: new(int64(10)), ImageInputTokens: new(int64(20)), CachedTextTokens: new(int64(4)), CachedImageTokens: new(int64(8))}}
	for _, tc := range []struct {
		name, model string
		d           RequestDetail
		status      string
		micros      int64
	}{
		{"speech-characters", "tts-1", RequestDetail{Media: &core.MediaUsage{Kind: "audio", Status: "estimated", InputCharacters: 120}}, mediaEstimated, 1800},
		{"speech-file", "gpt-transcribe", RequestDetail{Media: &core.MediaUsage{Kind: "speech", Status: "reported", Seconds: 60, Project: true}}, mediaReported, 4500},
		{"speech-token", "gpt-4o-transcribe", RequestDetail{Tokens: TokenStats{TotalTokens: 36, InputTokens: 30, OutputTokens: 6, ModalityTokens: &core.ModalityTokens{TextInputTokens: new(int64(10)), AudioInputTokens: new(int64(20)), TextOutputTokens: new(int64(6))}}}, mediaReported, 205},
		{"speech-transcribe", "gpt-live-transcribe", RequestDetail{Media: &core.MediaUsage{Kind: "speech", Status: "reported", Seconds: 4}}, mediaReported, 1133},
		{"speech-translate", "gpt-realtime-translate", RequestDetail{Media: &core.MediaUsage{Kind: "speech", Status: "estimated", Seconds: 60}}, mediaEstimated, 34000},
		{"ws-classified", rt, RequestDetail{Tokens: tokens}, mediaReported, 1944},
		{"unexpected-image-output", rt, RequestDetail{Tokens: TokenStats{OutputTokens: 12, TotalTokens: 12, ModalityTokens: &core.ModalityTokens{TextOutputTokens: new(int64(4)), AudioOutputTokens: new(int64(7)), ImageOutputTokens: new(int64(1))}}}, mediaPartial, 544},
		{"real-image", image, RequestDetail{Tokens: TokenStats{InputTokens: 20, OutputTokens: 515, TotalTokens: 535, ModalityTokens: &core.ModalityTokens{TextInputTokens: new(int64(20))}}}, mediaReported, 15550},
		{"cached-image", image, RequestDetail{Tokens: mixed}, mediaReported, 447},
		{"2.5-direct", "gpt-image-2.5-flare", RequestDetail{Tokens: mixed, RequestPath: "/v1/images/edits"}, mediaReported, 510},
		{"2.5-tool", "gpt-image-2.5-flare", RequestDetail{Tokens: mixed, RequestPath: "/v1/images/generations", Auxiliary: true}, mediaReported, 447},
		{"image-family", "gpt-image-2.6", RequestDetail{Tokens: mixed}, mediaEstimated, 447},
		{"partial-image", image, RequestDetail{Tokens: TokenStats{InputTokens: 100, OutputTokens: 2, TotalTokens: 102}}, mediaPartial, 60},
		{"old-unknown", image, RequestDetail{Tokens: TokenStats{TotalTokens: 400}}, mediaUnknown, -1},
		{"no-events", live, RequestDetail{}, mediaUnknown, -1},
		{"oauth", live, RequestDetail{Media: voice(8.8, false)}, mediaReported, 7333},
		{"project", live, RequestDetail{Media: voice(8.8, true)}, mediaReported, 12500},
		{"project-ws", live, RequestDetail{Media: voice(6, true), UpstreamTransport: core.TransportWebSocket}, mediaReported, 5000},
		{"project-over-15", live, RequestDetail{Media: voice(90, true)}, mediaReported, 75000},
		{"standby-video", live, RequestDetail{Media: &core.MediaUsage{Kind: "live", Status: "reported", Seconds: 150, ActiveSeconds: 120, VideoSeconds: 60, StandbySeconds: 30, Project: true}}, mediaReported, 130000},
		{"partial-live", live, RequestDetail{Media: &core.MediaUsage{Kind: "live", Status: "partial", Seconds: 8.8}}, mediaPartial, 7333},
		{"invalid-duration", live, RequestDetail{Media: voice(math.Inf(1), false)}, mediaUnknown, -1},
		{"duration-estimate", rt, RequestDetail{Media: voice(8.8, false)}, mediaEstimated, 7040},
		{"no-double-count", rt, RequestDetail{Tokens: tokens, Media: voice(8.8, false)}, mediaReported, 1944},
		{"no-audio-breakdown", rt, RequestDetail{Tokens: TokenStats{TotalTokens: 250, OutputTokens: 250}}, mediaUnknown, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := tc.d
			d.normalizeMedia(tc.model, "")
			page := []DetailEntry{{RequestDetail: d, Model: tc.model}}
			PriceMediaDetails(page, prices)
			got := page[0].MediaCost
			if got == nil || got.Status != tc.status {
				t.Fatalf("status: %+v", got)
			}
			if tc.micros < 0 {
				if got.AmountMicros != nil {
					t.Fatal("unknown shown as zero")
				}
				return
			}
			if got.AmountMicros == nil || *got.AmountMicros != tc.micros {
				t.Fatalf("cost %v want %d", *got.AmountMicros, tc.micros)
			}
			if tc.name == "duration-estimate" {
				if got.EstimateMethod != "audio_duration" || got.EstimatedInputTokens != 44 || got.EstimatedOutputTokens != 88 || got.InputOnlyMicros != 2816 || got.OutputOnlyMicros != 11264 || page[0].Tokens.TotalTokens != 0 {
					t.Fatalf("duration projection: %+v", got)
				}
			} else if got.AudioDurationEstimate != nil {
				t.Fatal("estimate used when not applicable")
			}
		})
	}
}

func TestMediaCostRetireRepriceAndRestore(t *testing.T) {
	stats := NewRequestStatistics()
	prices := mediaPriceFixture()
	now := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	const model = "gpt-realtime-2.1"
	add := func(i int, model string, metric *core.MediaUsage, d core.Detail) {
		stats.Record(t.Context(), core.Record{APIKey: "caller", AuthIndex: "slot", Model: model, Media: metric, Detail: d, RequestedAt: now.Add(time.Duration(i) * time.Second)})
	}
	for i := 0; i < 3; i++ {
		add(i, model, &core.MediaUsage{Kind: "live", Status: "reported", Seconds: 8.8}, core.Detail{})
		add(10+i, model, nil, core.Detail{InputTokens: 10, OutputTokens: 20, ModalityTokens: core.ModalityTokens{AudioInputTokens: new(int64(10)), AudioOutputTokens: new(int64(20))}})
	}
	check := func(s *RequestStatistics, want int64) {
		t.Helper()
		res := s.Costs(CostQuery{Prices: prices, Bucket: BucketHour})
		if len(res.ByModel) != 1 || res.Total.AmountMicros != want || res.ByModel[0].Cost.AmountMicros != want || res.ByModel[0].MediaStatus != mediaEstimated || res.ByAPI[0].Cost.AmountMicros != want || res.Coverage.TotalTokens != 90 || res.Coverage.CalculatedTokens != 90 || res.Coverage.CalculatedRequests != 6 || !res.Coverage.Estimated {
			t.Fatalf("wrong rollup: %d want %d, %+v", res.Total.AmountMicros, want, res.Coverage)
		}
		var sum int64
		for _, cell := range res.Series {
			sum += cell.Cost.AmountMicros
		}
		if sum != want {
			t.Fatalf("series %d", sum)
		}
		for range 3 {
			_, cost := s.AuthSummariesWithCosts([]string{"slot"}, prices)
			if cost["slot"].AmountMicros != want {
				t.Fatalf("auth: %v", cost)
			}
		}
	}
	check(stats, 25920)
	stats.SetMemoryRetention(2, 0)
	check(stats, 25920)
	snapshot := stats.Snapshot()
	data, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var loaded StatisticsSnapshot
	if err = json.Unmarshal(data, &loaded); err != nil {
		t.Fatal(err)
	}
	if err = loaded.Archive.validate(); err != nil {
		t.Fatal(err)
	}
	restored := NewRequestStatistics()
	restored.MergeSnapshot(loaded)
	check(restored, 25920)
	restored.MergeSnapshot(loaded)
	check(restored, 25920)
	path := filepath.Join(t.TempDir(), "usage.json")
	if saved, err := PersistRequestStatistics(path, stats); !saved || err != nil {
		t.Fatalf("persist failed %v %v", saved, err)
	}
	fromDisk := NewRequestStatistics()
	if loaded, _, err := RestoreRequestStatistics(path, fromDisk); !loaded || err != nil {
		t.Fatalf("restore failed %v %v", loaded, err)
	}
	check(fromDisk, 25920)
	rate := prices[model].Media
	rate.AudioInput *= 2
	rate.AudioOutput *= 2
	check(restored, 51840)
	check(fromDisk, 51840)
	check(stats, 51840)
	if restored.Snapshot().TotalTokens != 90 {
		t.Fatal("estimated tokens contaminated usage")
	}
}

func TestMediaWebRTCEvidenceSnapshot(t *testing.T) {
	stats := NewRequestStatistics()
	m := core.MediaUsage{Kind: "live", Status: "reported", Seconds: 4.4, WebRTCMode: "auto", WebRTCTransport: "direct", WebRTCControl: "shared", WebRTCReconnects: 1}
	stats.Record(t.Context(), core.Record{Model: "gpt-live-1.2", APIKey: "fixture", Media: &m})
	data, err := json.Marshal(stats.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var snapshot StatisticsSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	restored := NewRequestStatistics()
	restored.MergeSnapshot(snapshot)
	rows := restored.Details(DetailQuery{}).Items
	if len(rows) != 1 || rows[0].Media == nil || *rows[0].Media != m {
		t.Fatal("media diagnostics lost on restore")
	}
	result := restored.Costs(CostQuery{Prices: mediaPriceFixture()}).Total
	if result.AmountMicros != 3667 {
		t.Fatalf("transport evidence changed billing: %d", result.AmountMicros)
	}
}

func TestMediaSnapshotOwnershipAndLegacy(t *testing.T) {
	stats := NewRequestStatistics()
	m := &core.MediaUsage{Kind: "live", Status: "reported", Seconds: 60}
	stats.Record(t.Context(), core.Record{Model: "gpt-live-1.2", APIKey: "api", Media: m})
	m.Seconds = 1
	snap := stats.Snapshot()
	d := snap.APIs["api"].Models["gpt-live-1.2"].Details[0]
	if d.Media.Seconds != 60 {
		t.Fatal("ingestion borrowed source")
	}
	d.Media.Seconds = 2
	if stats.Details(DetailQuery{}).Items[0].Media.Seconds != 60 {
		t.Fatal("snapshot mutated ledger")
	}
	old := NewRequestStatistics()
	old.MergeSnapshot(StatisticsSnapshot{APIs: map[string]APISnapshot{"api": {Models: map[string]ModelSnapshot{"gpt-image-2": {Details: []RequestDetail{{Timestamp: time.Now().Add(-time.Minute), Tokens: TokenStats{InputTokens: 20, OutputTokens: 3, TotalTokens: 23, ModalityTokens: &core.ModalityTokens{TextInputTokens: new(int64(20))}}}}}}}}})
	if got := old.Costs(CostQuery{Prices: mediaPriceFixture()}).Total.AmountMicros; got != 190 {
		t.Fatalf("historical image %v", got)
	}
}

func BenchmarkMediaCostEvidence(b *testing.B) {
	row := RequestDetail{Tokens: TokenStats{InputTokens: 128, OutputTokens: 28, TotalTokens: 156, ModalityTokens: &core.ModalityTokens{TextInputTokens: new(int64(128)), AudioOutputTokens: new(int64(19)), TextOutputTokens: new(int64(9))}}}
	row.normalizeMedia("gpt-realtime-2.1", "")
	b.ReportAllocs()
	for b.Loop() {
		if mediaEvidence(&row).Audio.Output != 19 {
			b.Fatal("bad audio")
		}
	}
}

func TestMediaCustomPriceMixedMeasurements(t *testing.T) {
	const name = "gpt-realtime-2.1"
	s := NewRequestStatistics()
	prices := map[string]ModelPrice{name: {InputPerMillion: 1, OutputPerMillion: 3}}
	add := func(i int, m *core.MediaUsage, d core.Detail) {
		s.Record(t.Context(), core.Record{APIKey: "api", AuthIndex: "account", Model: name, Media: m, Detail: d, RequestedAt: time.Now().Add(-time.Duration(i) * time.Second)})
	}
	add(1, &core.MediaUsage{Kind: "live", Status: "reported", Seconds: 8.8}, core.Detail{})
	add(2, nil, core.Detail{InputTokens: 30, OutputTokens: 50})
	check := func(want string) {
		t.Helper()
		r := s.Costs(CostQuery{Prices: prices})
		if r.Total.AmountMicros != 488 || r.Coverage.CalculatedTokens != 80 || r.Coverage.CalculatedRequests != 2 || r.ByModel[0].MediaStatus != want {
			t.Fatalf("wrong mixed cost %v %+v %+v", r.Total, r.Coverage, r.ByModel)
		}
	}
	check(mediaEstimated)
	add(3, &core.MediaUsage{Kind: "live", Status: "unknown"}, core.Detail{})
	add(4, nil, core.Detail{TotalTokens: 5})
	check(mediaPartial)
	s.SetMemoryRetention(1, 0)
	check(mediaPartial)
	rows := s.Details(DetailQuery{}).Items
	PriceMediaDetails(rows, prices)
	if len(rows) != 1 || rows[0].MediaCost == nil || rows[0].MediaCost.EstimatedOutputTokens != 88 {
		t.Fatal("missing estimate")
	}
}

func TestMediaMixedCoverageAndTimeImport(t *testing.T) {
	const model = "gpt-live-1.2"
	now := time.Now().Add(-time.Second)
	s := NewRequestStatistics()
	records := []RequestDetail{{Timestamp: now, AuthIndex: "account", Media: &core.MediaUsage{Kind: "live", Status: "reported", Seconds: 60}},
		{Timestamp: now, AuthIndex: "account", Media: &core.MediaUsage{Kind: "live", Status: "reported", Seconds: 30}}}
	snap := StatisticsSnapshot{APIs: map[string]APISnapshot{"api": {Models: map[string]ModelSnapshot{model: {Details: records}}}}}
	s.MergeSnapshot(snap)
	s.MergeSnapshot(snap)
	s.Record(t.Context(), core.Record{APIKey: "api", AuthIndex: "account", Model: "missing-rate", Detail: core.Detail{InputTokens: 10}})
	a, costs := s.AuthSummariesWithCosts([]string{"account"}, mediaPriceFixture())
	if len(a) != 1 || costs["account"].Status != "partial" || costs["account"].AmountMicros != 75000 {
		t.Fatalf("mixed evidence: %+v", costs)
	}
}

func TestMediaImageBatchCoverage(t *testing.T) {
	s := NewRequestStatistics()
	const name = "gpt-image-2"
	now := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for i := range 2 {
		r := core.Record{Provider: "chatgpt-web", APIKey: "api", AuthIndex: "slot", Model: name, RequestedAt: now.Add(time.Duration(i) * time.Second), ImageAggregation: core.ImageAggregation{Role: "attempt", BatchID: "b", ImageIndex: i, Requested: 2}}
		s.Record(t.Context(), r)
		r.Auxiliary = true
		r.Detail = core.Detail{OutputTokens: 42}
		s.Record(t.Context(), r)
		r.Auxiliary = false
		r.Detail = core.Detail{}
		r.ImageAggregation.Role = "delivery"
		r.ImageAggregation.Metered = true
		s.Record(t.Context(), r)
	}
	check := func(s *RequestStatistics) {
		t.Helper()
		r := s.Costs(CostQuery{Prices: mediaPriceFixture()})
		if r.Coverage.TotalRequests != 2 || r.Coverage.CalculatedRequests != 2 || r.Coverage.TotalTokens != 84 || r.Total.AmountMicros != 2520 || r.ByModel[0].MediaStatus != mediaEstimated {
			t.Fatalf("batch mismatch %+v %+v", r.Coverage, r.ByModel)
		}
	}
	check(s)
	s.SetMemoryRetention(1, 0)
	check(s)
	copy := NewRequestStatistics()
	snap := s.Snapshot()
	if err := snap.Archive.validate(); err != nil {
		t.Fatal(err)
	}
	copy.MergeSnapshot(snap)
	check(copy)
}
