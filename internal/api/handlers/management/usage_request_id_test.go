package management

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageDetailsRequestIDExact(t *testing.T) {
	h, stats, _ := newUsageHandlerForTest(t)
	const short = "a1b2c3d4"
	const full = short + "-d310-43db-8dc5-5a9a5582b401"
	for _, id := range []string{short, full, ""} {
		stats.Record(t.Context(), core.Record{
			RequestID: id, UpstreamRequestID: short,
			CorrelationIDs: core.CorrelationIDs{ClientRequestID: full, SessionID: short, ParentSessionID: full},
		})
	}
	get := func(id string, want int) {
		t.Helper()
		c, w := newUsageRequestContext(executionDetailsPath + "?request_id=" + id)
		h.UsageReports().GetUsageDetails(c)
		var page usage.DetailPage
		decodeUsageResponse(t, w, &page)
		if w.Header().Get("Cache-Control") != "no-store" || !strings.Contains(w.Body.String(), "\"request_id_supported\":true") ||
			page.Total != want || page.TotalMatched != want || page.Items == nil || page.Details == nil || len(page.Items) != want || len(page.Details) != want {
			t.Fatalf("request_id=%q: unexpected metadata or rows: %s", id, w.Body)
		}
		for i, row := range page.Items {
			if row.RequestID != id || page.Details[i].RequestID != id {
				t.Fatal("matched a different CPA ID")
			}
		}
	}
	get(short, 1)
	get(full, 1)
	for _, id := range []string{full[:12], full[9:], strings.ToUpper(full), "00000000"} {
		get(id, 0)
	}
	for _, raw := range []string{"", "%20", "%00", "%ff", "%ZZ", short + "%09", "%20" + short, short + "&request_id=" + full, strings.Repeat("x", maxUsageRequestIDBytes+1)} {
		c, w := newUsageRequestContext(executionDetailsPath + "?request_id=" + raw)
		h.UsageReports().GetUsageDetails(c)
		if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), short) {
			t.Fatalf("malformed request_id returned %d: %s", w.Code, w.Body)
		}
	}
	h.SetUsageStatistics(nil)
	get(full, 0)
}

func TestUsageDetailsRequestIDPages(t *testing.T) {
	h, stats, _ := newUsageHandlerForTest(t)
	const id = "93fa2f90-9811-4da7-8f56-f264a2de2998"
	const total = usage.MaxDetailsLimit + 3
	base := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	row := core.Record{RequestID: id, RequestedAt: base, Model: "text", AuthIndex: "slot", CorrelationIDs: core.CorrelationIDs{SessionID: "session"}}
	// All public sort keys tie. Token counts identify rows across pages.
	for i := 1; i <= total; i++ {
		row.Detail.TotalTokens = int64(i)
		stats.Record(t.Context(), row)
	}
	for _, change := range []func(*core.Record){
		func(r *core.Record) { r.RequestedAt = base.Add(-time.Nanosecond) },
		func(r *core.Record) { r.RequestedAt = base.Add(time.Second) },
		func(r *core.Record) { r.RequestID = id[:8] },
		func(r *core.Record) { r.SessionID = "other" },
		func(r *core.Record) { r.AuthIndex = "other" },
		func(r *core.Record) { r.ImageAggregation.Role = "attempt" },
	} {
		other := row
		change(&other)
		stats.Record(t.Context(), other)
	}
	const path = executionDetailsPath + "?request_id=" + id + "&limit=1000&auth_index=slot" +
		"&from=2026-12-14T05:30:00%2B05:30&to=2026-12-14T05:30:01%2B05:30"
	get := func(extra string, status int) usage.DetailPage {
		t.Helper()
		c, w := newUsageRequestContext(path + extra)
		c.Request.Header.Set(usageSessionHeader, encodeUsageSession("session"))
		h.UsageReports().GetUsageDetails(c)
		if w.Code != status {
			t.Fatalf("status = %d, want %d", w.Code, status)
		}
		var p usage.DetailPage
		if status == http.StatusOK {
			decodeUsageResponse(t, w, &p)
		}
		return p
	}
	if all := get("", 200); all.Total != total+1 {
		t.Fatal("missing image attempt in default view")
	}
	const delivery = "&image_aggregation_role=delivery"
	first := get(delivery, 200)
	if first.Total != total || first.NextOffset != usage.MaxDetailsLimit || !first.HasMore || first.Snapshot == "" {
		t.Fatal("missing continuation for repeated ID")
	}
	row.Detail.TotalTokens++
	stats.Record(t.Context(), row)
	next := fmt.Sprintf("%s&offset=%d&snapshot=%s", delivery, first.NextOffset, first.Snapshot)
	second := get(next, 200)
	if second.Total != total || second.HasMore || len(second.Items) != 3 || second.Offset != first.NextOffset || len(first.Items) != first.NextOffset {
		t.Fatal("late insertion changed the visible page")
	}
	for _, page := range []usage.DetailPage{first, second} {
		for i, item := range page.Items {
			if item.RequestID != id || item.Tokens.TotalTokens != int64(total-page.Offset-i) {
				t.Fatalf("wrong row at %d", page.Offset+i)
			}
		}
	}
	stats.Clear()
	get(next, http.StatusConflict)
}
