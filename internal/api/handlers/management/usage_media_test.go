package management

import (
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageMediaPricesAndDetailEvidence(t *testing.T) {
	h, stats, _ := newUsageHandlerForTest(t)
	ctx, w := newUsagePricingRequest(http.MethodGet, "")
	h.Settings().GetUsagePrices(ctx)
	var catalog struct {
		Media  map[string]config.UsageMediaPrice `json:"media_defaults"`
		AsOf   string                            `json:"media_defaults_as_of"`
		Custom map[string]config.UsageModelPrice `json:"models"`
	}
	decodeUsageResponse(t, w, &catalog)
	if catalog.Media["gpt-live-1.2"].Video != 0.07 || catalog.Media["gpt-realtime-2.1"].AudioOutput != 64 || catalog.Media["gpt-image-2.6-flare"].ImageOutput != 30 || len(catalog.Custom) != 0 || catalog.AsOf != config.UsageMediaPricesAsOf {
		t.Fatal("media catalog missing or mixed with overrides")
	}
	now := time.Now().UTC().Add(-time.Minute)
	stats.Record(t.Context(), core.Record{APIKey: "fixture", Model: "gpt-realtime-2.1", RequestedAt: now, Media: &core.MediaUsage{Kind: "live", Status: "reported", Seconds: 8.8, ActiveSeconds: 8.8}})
	stats.Record(t.Context(), core.Record{APIKey: "fixture", Model: "gpt-live-1.2", RequestedAt: now.Add(-time.Second), Media: &core.MediaUsage{Kind: "live", Status: "unknown"}})
	stats.Record(t.Context(), core.Record{APIKey: "fixture", Model: "gpt-6.3-astra", RequestedAt: now.Add(-2 * time.Second), Detail: core.Detail{InputTokens: 10}})
	c, rec := newUsageRequestContext(executionDetailsPath)
	h.UsageReports().GetUsageDetails(c)
	var page usage.DetailPage
	decodeUsageResponse(t, rec, &page)
	for _, entries := range [][]usage.DetailEntry{page.Items, page.Details} {
		if len(entries) != 3 {
			t.Fatal("missing entries")
		}
		row := entries[0]
		if row.Media == nil || row.Media.Status != "reported" || row.Media.Kind != "realtime" || row.MediaCost == nil || row.MediaCost.Status != "estimated" || row.MediaCost.AmountMicros == nil || *row.MediaCost.AmountMicros != 7040 || row.MediaCost.AudioDurationEstimate == nil || row.MediaCost.EstimatedInputTokens != 44 || row.Tokens.TotalTokens != 0 {
			t.Fatalf("unexpected estimate: %+v", row.MediaCost)
		}
		if entries[1].MediaCost == nil || entries[1].MediaCost.AmountMicros != nil || entries[1].MediaCost.Status != "unknown" {
			t.Fatal("missing event became zero")
		}
		if entries[2].Media != nil || entries[2].MediaCost != nil {
			t.Fatal("text detail changed")
		}
	}
	c, rec = newUsageRequestContext("/v0/management/usage/costs")
	h.UsageReports().GetUsageCosts(c)
	var costs usage.CostResult
	decodeUsageResponse(t, rec, &costs)
	if costs.Total.AmountMicros != 7120 || !costs.Coverage.Estimated || costs.Coverage.CalculatedRequests != 2 || costs.Coverage.TotalTokens != 10 {
		t.Fatalf("incorrect estimate or coverage %+v", costs.Coverage)
	}
}
