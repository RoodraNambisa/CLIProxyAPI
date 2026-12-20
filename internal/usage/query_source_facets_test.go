package usage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestVisibleSourceFacetsBeforeRanking(t *testing.T) {
	stats := NewRequestStatistics()
	now := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	add := func(auth, source string, at time.Time, n int) {
		t.Helper()
		for range n {
			stats.recordPreparedLocked(preparedUsageRecord{apiName: "client", modelName: "model", detail: RequestDetail{AuthIndex: auth, Source: source, Timestamp: at, Tokens: TokenStats{TotalTokens: 42}}}, now)
		}
	}
	// Withhold a source even if its other appearances are in range and the
	// withheld value itself was recorded outside the visible range.
	add("hidden", "shared", now.Add(-48*time.Hour), 1)
	add("ok", "shared", now, 120)
	add("ok", "omitted", now, 100)
	for i := range 50 {
		add("ok", fmt.Sprintf("item-%02d", i), now, 1+i%3)
	}
	policy := SourceFacetPolicy{Withheld: map[string]struct{}{"hidden": {}}, Allow: func(value string) bool { return value != "omitted" }}
	for _, window := range []TimeRange{{}, {From: now, To: now.Add(time.Minute)}} {
		items, total, err := stats.VisibleSourceFacets(t.Context(), window, "", 4, policy)
		if err != nil || total != 50 || len(items) != 4 {
			t.Fatalf("expected four visible rows from 50, got %d/%d (%v)", len(items), total, err)
		}
		for i, item := range items {
			if item.Value != fmt.Sprintf("item-%02d", 2+3*i) || item.TotalRequests != 3 || item.TotalTokens != 126 || item.LastUsedAt == nil || !item.LastUsedAt.Equal(now) {
				t.Fatalf("incorrect ordering or counters for item %d", i)
			}
		}
		items, total, err = stats.VisibleSourceFacets(t.Context(), window, "SHARED", 1, policy)
		if err != nil || total != 0 || len(items) != 0 {
			t.Fatal("a protected value was searchable")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := stats.VisibleSourceFacets(ctx, TimeRange{}, "", 10, policy); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation ignored")
	}
}
