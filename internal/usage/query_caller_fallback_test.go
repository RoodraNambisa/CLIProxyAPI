package usage

import (
	"maps"
	"path/filepath"
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestCallerFallbackPreservesStatistics(t *testing.T) {
	s := NewRequestStatistics()
	ctx := t.Context()
	const route = "POST /v1/responses"
	httpCtx := coreusage.WithRequestMetadata(ctx, coreusage.RequestMetadata{APIIdentifier: route})
	s.Record(ctx, coreusage.Record{Provider: "codex", Model: "fixture", Detail: coreusage.Detail{InputTokens: 5}})
	s.Record(httpCtx, coreusage.Record{Provider: "codex", Model: "fixture", Detail: coreusage.Detail{InputTokens: 3}})
	s.Record(ctx, coreusage.Record{Model: "fixture", Failed: true})
	s.Record(ctx, coreusage.Record{APIKey: " ", Provider: "codex", Model: "fixture"})

	snap := s.Snapshot()
	if snap.TotalRequests != 4 || snap.FailureCount != 1 || snap.TotalTokens != 8 ||
		snap.APIs["codex"].TotalRequests != 1 || snap.APIs[route].TotalRequests != 1 || snap.APIs["unknown"].TotalRequests != 2 {
		t.Fatal("fallback dimensions changed the original totals")
	}
	price := CostQuery{Prices: map[string]ModelPrice{"fixture": {InputPerMillion: 2}}}
	if got := s.Costs(price).Total.AmountMicros; got != 16 {
		t.Fatalf("fallback cost = %d, want 16", got)
	}
	if keys, redact, err := s.RetainedCallerKeysContext(ctx, 128); err != nil || len(keys)+len(redact) != 0 {
		t.Fatal("a fallback was treated as a key or a redaction term")
	}
	for _, key := range []string{"codex", route, "unknown"} {
		s.Record(httpCtx, coreusage.Record{APIKey: key, Provider: "codex", Model: "fixture"})
	}
	want := map[string]int64{"codex": 1, route: 1, "unknown": 1}
	counts, redact, err := s.CallerCountsContext(ctx, TimeRange{}, 128)
	if err != nil || !maps.Equal(counts, want) || len(redact) != 0 {
		t.Fatal("explicit keys sharing a fallback dimension must be counted separately")
	}
}

func TestCallerFallbackRangeAndRemoval(t *testing.T) {
	s := NewRequestStatistics()
	ctx := t.Context()
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	record := func(second int, key, auth string, aux bool) {
		s.Record(ctx, coreusage.Record{APIKey: key, Provider: "codex", AuthIndex: auth,
			RequestedAt: base.Add(time.Duration(second) * time.Second), Auxiliary: aux})
	}
	record(0, "", "outside", false)
	record(15, "", "fallback", false)
	record(60, "codex", "key", false)
	record(70, "", "fallback", false)
	record(80, "codex", "aux", true)
	record(150, "", "outside", false)
	record(135, "", "fallback", false)
	record(140, "codex", "key", false)
	r := TimeRange{From: base.Add(10 * time.Second), To: base.Add(145 * time.Second)}
	check := func(want int64) {
		t.Helper()
		for _, window := range []TimeRange{{}, r} {
			got, redact, err := s.CallerCountsContext(ctx, window, 128)
			if err != nil || !maps.Equal(got, map[string]int64{"codex": want}) || len(redact) != 0 {
				t.Fatalf("mixed caller count = %d, want %d", got["codex"], want)
			}
		}
	}
	check(2)
	s.mu.Lock()
	s.rebuildLocked()
	s.mu.Unlock()
	check(2)
	s.RemoveAuthIndexes([]string{"fallback"})
	check(2)
	s.RemoveAuthIndexes([]string{"key"})
	keys, _, err := s.RetainedCallerKeysContext(ctx, 128)
	if err != nil || !maps.Equal(keys, map[string]int64{"codex": 0}) {
		t.Fatal("an auxiliary row still needs its caller label")
	}
	counts, extra, err := s.CallerCountsContext(ctx, TimeRange{}, 128)
	if _, protected := extra["codex"]; err != nil || len(counts) != 0 || !protected {
		t.Fatal("an auxiliary-only caller should only protect notes")
	}
	s.RemoveAuthIndexes([]string{"aux"})
	if keys, extra, err := s.RetainedCallerKeysContext(ctx, 128); err != nil || len(keys)+len(extra) != 0 {
		t.Fatal("fallback rows kept a deleted key alive")
	}
}

func TestCallerFallbackArchiveAndLegacyRestore(t *testing.T) {
	s := NewRequestStatistics()
	ctx := t.Context()
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for i, r := range []coreusage.Record{
		{Provider: "codex"}, {Provider: "codex", Auxiliary: true},
		{Provider: "mixed"}, {APIKey: "mixed", Auxiliary: true},
		{APIKey: "retired"}, {Provider: "retired"}, {Provider: "codex"},
	} {
		r.RequestedAt = base.Add(time.Duration(i) * time.Second)
		r.Model = "fixture"
		s.Record(ctx, r)
	}
	if n := s.SetMemoryRetention(2, 0); n != 5 {
		t.Fatalf("evicted %d rows, want 5", n)
	}
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	if _, err := PersistRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	restored := prepareHistory(t, path)
	for _, stats := range []*RequestStatistics{s, restored} {
		keys, extra, err := stats.RetainedCallerKeysContext(ctx, 128)
		if err != nil || len(keys) != 0 || !maps.Equal(extra, map[string]struct{}{"mixed": {}, "retired": {}}) {
			t.Fatal("only archived dimensions with possible key material should protect notes")
		}
		assertLifetime(t, stats, 5, 0)
	}
	// Old snapshots have no provenance. Even a provider-shaped API name
	// must remain protected and count as a possible key.
	legacy := StatisticsSnapshot{APIs: map[string]APISnapshot{"codex": {Models: map[string]ModelSnapshot{
		"fixture": {Details: []RequestDetail{{Timestamp: base.Add(time.Minute)}}},
	}}}}
	if result, err := restored.ImportSnapshot(legacy); err != nil || result.Added != 1 {
		t.Fatalf("legacy import = %+v, %v", result, err)
	}
	keys, _, err := restored.RetainedCallerKeysContext(ctx, 128)
	if err != nil || !maps.Equal(keys, map[string]int64{"codex": 1}) {
		t.Fatal("legacy row lost protection or included keyless requests")
	}
	restored.SetMemoryRetention(1, 0)
	restored.Record(ctx, coreusage.Record{Provider: "codex", Model: "fixture", RequestedAt: base.Add(2 * time.Minute)})
	keys, extra, err := restored.RetainedCallerKeysContext(ctx, 128)
	if _, protected := extra["codex"]; err != nil || !protected || len(keys) != 0 {
		t.Fatal("mixed archive lost protection for the last possible key")
	}
}
