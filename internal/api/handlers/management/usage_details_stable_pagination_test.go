package management

import (
	"fmt"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// A fixed dataset must not lose or repeat requests across offset pages.
// Requests 200 and 201 share every public sort key, but have different IDs.
func TestUsageDetailsHandlerStablePaginationAcrossTiedRows(t *testing.T) {
	handler, stats, _ := newUsageHandlerForTest(t)
	const total = 202
	end := time.Date(2026, 12, 13, 12, 0, 0, 123000000, time.UTC)
	for i := total; i >= 1; i-- {
		age := i
		if i == 201 {
			age = 200
		}
		stats.Record(t.Context(), coreusage.Record{
			APIKey: "fixture", Model: "same", AuthIndex: "slot",
			RequestedAt: end.Add(-time.Duration(age) * time.Millisecond),
			RequestID:   fmt.Sprintf("row-%03d", i),
		})
	}
	const path = "/v0/management/usage/details?from=2026-12-12T12:00:00.123Z&to=2026-12-13T12:00:00.123Z&limit=200&sort_by=created_at&sort_order=desc&image_aggregation_role=delivery"
	get := func(offset int) usage.DetailPage {
		t.Helper()
		ctx, w := newUsageRequestContext(fmt.Sprintf("%s&offset=%d", path, offset))
		handler.UsageReports().GetUsageDetails(ctx)
		var page usage.DetailPage
		decodeUsageResponse(t, w, &page)
		if page.Total != total || page.Offset != offset || len(page.Items) != min(200, total-offset) {
			t.Fatalf("unexpected page at %d: total=%d offset=%d size=%d", offset, page.Total, page.Offset, len(page.Items))
		}
		return page
	}
	first := get(0)
	if !first.HasMore || first.NextOffset != 200 {
		t.Fatal("expected a second page at offset 200")
	}
	second := get(first.NextOffset)
	if second.HasMore {
		t.Fatal("unexpected third page")
	}
	counts := make(map[string]int, total)
	for _, page := range []usage.DetailPage{first, second} {
		for _, row := range page.Items {
			counts[row.RequestID]++
		}
	}
	for i := 1; i <= total; i++ {
		id := fmt.Sprintf("row-%03d", i)
		if counts[id] != 1 {
			t.Errorf("%s occurs %d times, want exactly once", id, counts[id])
		}
	}
}

func TestUsageDetailsSnapshotHandlesLateCompletions(t *testing.T) {
	handler, stats, _ := newUsageHandlerForTest(t)
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	record := func(id string, second int) {
		stats.Record(t.Context(), coreusage.Record{APIKey: "fixture", Model: "text", AuthIndex: "slot",
			RequestedAt: base.Add(time.Duration(second) * time.Second), RequestID: id})
	}
	const path = "/v0/management/usage/details?limit=2&sort_by=created_at&sort_order=desc&to=2026-12-13T12:01:00Z"
	get := func(query string, status int) usage.DetailPage {
		t.Helper()
		ctx, w := newUsageRequestContext(path + query)
		handler.UsageReports().GetUsageDetails(ctx)
		if w.Code != status {
			t.Fatalf("status=%d, want %d", w.Code, status)
		}
		var page usage.DetailPage
		if status == 200 {
			decodeUsageResponse(t, w, &page)
		}
		return page
	}
	for i := 1; i <= 5; i++ {
		record(fmt.Sprintf("row%d", i), i)
	}
	first := get("", 200)
	if first.Snapshot == "" || first.Items[0].RequestID != "row5" {
		t.Fatal("missing first-page boundary")
	}
	record("late", 6)
	record("outside", 70)
	for _, filter := range []string{"", "&auth_index=slot&image_aggregation_role=delivery"} {
		second := get(filter+"&offset=2&snapshot="+first.Snapshot, 200)
		if second.Snapshot != first.Snapshot || second.Total != 5 || second.Items[0].RequestID != "row3" || second.Items[1].RequestID != "row2" {
			t.Fatalf("late request shifted next page: %+v", second)
		}
		last := get(filter+"&offset=4&snapshot="+second.Snapshot, 200)
		if last.HasMore || len(last.Items) != 1 || last.Items[0].RequestID != "row1" {
			t.Fatalf("bad final page: %+v", last)
		}
	}
	if page := get("", 200); page.Total != 6 || page.Items[0].RequestID != "late" {
		t.Fatal("refresh failed to advance snapshot")
	}
	if page := get("&offset=2", 200); page.Total != 6 || page.Items[0].RequestID != "row4" {
		t.Fatal("legacy page no longer uses current data")
	}
	for _, invalid := range []string{"", "new", "malformed", first.Snapshot + "&snapshot=bad"} {
		get("&offset=2&snapshot="+invalid, 400)
	}
	stats.Clear()
	for i := 1; i <= 6; i++ {
		record("new", i)
	}
	get("&offset=2&snapshot="+first.Snapshot, 409)
}
