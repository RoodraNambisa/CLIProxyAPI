package management

import (
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestManagementOutputTPS(t *testing.T) {
	h, stats, manager := newUsageHandlerForTest(t)
	slow := registerUsageAuthForTest(t, manager, "slow", "slow.json", "codex", "Slow", "")
	fast := registerUsageAuthForTest(t, manager, "fast", "fast.json", "codex", "Fast", "")
	empty := registerUsageAuthForTest(t, manager, "empty", "empty.json", "codex", "Empty", "")
	now := time.Now().UTC().Truncate(time.Minute)
	for i, row := range []struct {
		auth, model string
		sec, output int64
	}{
		{slow, "a", 10, 900}, {fast, "a", 1, 200}, {slow, "b", 1, 12},
	} {
		stats.Record(t.Context(), coreusage.Record{APIKey: "fixture", AuthIndex: row.auth, Model: row.model, RequestedAt: now.Add(time.Duration(i-4) * time.Minute),
			Latency: time.Duration(row.sec) * time.Second, TTFT: time.Duration(row.sec) * 800 * time.Millisecond,
			Detail: coreusage.Detail{OutputTokens: row.output, ReasoningTokens: row.output / 2}})
	}
	ctx, rec := newUsageRequestContext("/usage/summary?include_sources=false")
	h.UsageReports().GetUsageSummary(ctx)
	var summary struct {
		Usage usage.SummarySnapshot `json:"usage"`
	}
	decodeUsageResponse(t, rec, &summary)
	if summary.Usage.Performance.TPSSamples != 3 || summary.Usage.Models["a"].Performance.TPS != 100 || summary.Usage.APIs["fixture"].Models["b"].Performance.TPS != 12 {
		t.Fatalf("summary rates: %+v", summary)
	}
	ctx, rec = newUsageRequestContext("/usage/details?limit=2")
	h.UsageReports().GetUsageDetails(ctx)
	var page usage.DetailPage
	decodeUsageResponse(t, rec, &page)
	if len(page.Items) != 2 || page.Items[1].TPS == nil || *page.Items[1].TPS != 200 || len(page.Details) != 2 || page.Details[0].TPS == nil || *page.Details[0].TPS != 12 {
		t.Fatalf("detail rates: %s", rec.Body)
	}
	for _, order := range []string{"asc", "desc"} {
		ctx, rec = newUsageRequestContext("/usage/auths?paged=true&sort_by=tps&sort_order=" + order)
		h.UsageReports().GetUsageAuthSummaries(ctx)
		var rows struct {
			Auths []usage.AuthUsageSnapshot `json:"auths"`
		}
		decodeUsageResponse(t, rec, &rows)
		first := 0
		if order == "asc" {
			first = 1
		}
		if len(rows.Auths) != 3 || rows.Auths[first].AuthIndex != fast || rows.Auths[first].Performance.TPS != 200 || rows.Auths[2].AuthIndex != empty {
			t.Fatalf("sort by tps %s: %s", order, rec.Body)
		}
	}
	ctx, rec = newUsageRequestContext("/usage/auths/" + slow + "/models?from=" + now.Add(-3*time.Minute).Format(time.RFC3339) + "&to=" + now.Format(time.RFC3339))
	ctx.Params = append(ctx.Params, gin.Param{Key: "auth_index", Value: slow})
	h.UsageReports().GetUsageAuthModelSummaries(ctx)
	var detail struct {
		Auth           usage.AuthUsageSnapshot        `json:"auth"`
		Models         []usage.AuthModelUsageSnapshot `json:"models"`
		RangeSupported bool                           `json:"range_supported"`
	}
	decodeUsageResponse(t, rec, &detail)
	if !detail.RangeSupported || detail.Auth.TotalRequests != 1 || detail.Auth.Performance.TPS != 12 || len(detail.Models) != 1 || detail.Models[0].Model != "b" || detail.Models[0].Performance.TPS != 12 {
		t.Fatalf("credential model window: %s", rec.Body)
	}
	ctx, rec = newUsageRequestContext("/usage/auths/" + slow + "/models?from=bad")
	ctx.Params = append(ctx.Params, gin.Param{Key: "auth_index", Value: slow})
	h.UsageReports().GetUsageAuthModelSummaries(ctx)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad range returned %d", rec.Code)
	}
}
