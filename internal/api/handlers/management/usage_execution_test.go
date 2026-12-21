package management

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

const executionDetailsPath = "/v0/management/usage/details"

func encodeUsageSession(id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(id))
}

func TestUsageDetailsExecutionSessionSnapshot(t *testing.T) {
	h, stats, _ := newUsageHandlerForTest(t)
	const session = "fixture/会话?+"
	base := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	req := core.WithRequestMetadata(t.Context(), core.RequestMetadata{ClientIP: "192.0.2.3", Path: "/v1/responses"})
	row := core.Record{
		APIKey: "fixture", AuthIndex: "slot", Model: "model", Source: "source", RequestedAt: base,
		CorrelationIDs: core.CorrelationIDs{SessionID: session},
		Execution:      core.ExecutionInfo{Attempts: 2}, Detail: core.Detail{TotalTokens: 100},
	}
	// The middle two rows tie on all public sort keys across a page boundary.
	for i, tokens := range []int64{3, 7, 5, 10, 7} {
		current := row
		current.RequestID = fmt.Sprint(i)
		current.Detail.TotalTokens = tokens
		stats.Record(req, current)
	}
	for _, change := range []func(*core.Record){
		func(r *core.Record) { r.SessionID += "-other" },
		func(r *core.Record) { r.SessionID, r.ParentSessionID = "child", session },
		func(r *core.Record) { r.SessionID, r.ClientRequestID = "", session },
		func(r *core.Record) { r.Execution.Attempts = 1 },
		func(r *core.Record) { r.Failed = true },
		func(r *core.Record) { r.AuthIndex, r.RequestID = "other", "other-slot" },
		func(r *core.Record) { r.ImageAggregation.Role = "attempt" },
		func(r *core.Record) { r.RequestedAt = base.Add(-time.Second) },
		func(r *core.Record) { r.RequestedAt = base.Add(time.Minute) },
	} {
		current := row
		change(&current)
		stats.Record(req, current)
	}
	const path = executionDetailsPath + "?execution_filter=retried&limit=2&sort_by=tokens&sort_order=desc" +
		"&from=2026-12-14T00:00:00Z&to=2026-12-14T00:01:00Z&image_aggregation_role=delivery" +
		"&failed=false&client_ip=192.0.2.3&source=source&api=fixture&model=model&request_path=responses"
	get := func(extra string, wantTotal int, wantIDs ...string) usage.DetailPage {
		t.Helper()
		c, w := newUsageRequestContext(path + extra)
		c.Request.Header.Set("X-CPA-Usage-Session", encodeUsageSession(session))
		h.UsageReports().GetUsageDetails(c)
		var page usage.DetailPage
		decodeUsageResponse(t, w, &page)
		if w.Header().Get("Cache-Control") != "no-store" || strings.Contains(w.Body.String(), encodeUsageSession(session)) {
			t.Fatal("session filter was cached or echoed")
		}
		if !page.ExecutionFiltersSupported || !page.WebsocketFiltersSupported || !page.RequestPathSupported || page.Total != wantTotal || page.TotalMatched != wantTotal ||
			len(page.Items) != len(wantIDs) || len(page.Details) != len(wantIDs) {
			t.Fatalf("unexpected page totals %d/%d, size %d", page.Total, page.TotalMatched, len(page.Items))
		}
		for i, id := range wantIDs {
			if page.Items[i].RequestID != id || page.Details[i].RequestID != id || page.Items[i].SessionID != session {
				t.Fatalf("offset %d item %d: got %q, want %q", page.Offset, i, page.Items[i].RequestID, id)
			}
		}
		return page
	}
	const auth = "&auth_index=slot"
	first := get(auth, 5, "3", "4")
	if first.Snapshot == "" || first.NextOffset != 2 || !first.HasMore {
		t.Fatal("missing filtered paging boundary")
	}
	row.RequestID = "late"
	stats.Record(req, row)
	second := get(auth+"&offset=2&snapshot="+first.Snapshot, 5, "1", "2")
	if second.Snapshot != first.Snapshot || second.NextOffset != 4 || !second.HasMore {
		t.Fatal("filtered paging boundary advanced")
	}
	last := get(auth+"&offset=4&snapshot="+second.Snapshot, 5, "0")
	if last.HasMore || last.NextOffset != 0 || last.Snapshot != "" {
		t.Fatal("unexpected continuation after final page")
	}
	get(auth, 6, "late", "3")
	get("", 7, "late", "other-slot")
}

func TestUsageDetailsSessionValidation(t *testing.T) {
	h, stats, _ := newUsageHandlerForTest(t)
	const masked = "sha256:0123456789abcdef0123456789abcdef"
	maxID := strings.Repeat("é", 128)
	for _, id := range []string{masked, maxID, ""} {
		stats.Record(t.Context(), core.Record{CorrelationIDs: core.CorrelationIDs{SessionID: id}, RequestID: "fixture-log"})
	}
	for _, id := range []string{masked, maxID, strings.ToUpper(masked), masked[7:], "fixture-log"} {
		c, w := newUsageRequestContext(executionDetailsPath)
		c.Request.Header.Set("X-CPA-Usage-Session", encodeUsageSession(id))
		h.UsageReports().GetUsageDetails(c)
		var page usage.DetailPage
		decodeUsageResponse(t, w, &page)
		if id == masked || id == maxID {
			if page.Total != 1 || len(page.Items) != 1 || page.Items[0].SessionID != id {
				t.Fatal("recorded session was not matched exactly")
			}
		} else if page.Total != 0 || strings.Contains(w.Body.String(), id) {
			t.Fatal("unmatched session filter disclosed data")
		}
	}
	for _, values := range [][]string{
		{""}, {"Zg=="}, {"Zh"}, {"Zg\r\n"}, {"+w"}, {"/w"}, {"A"}, {"%%%"},
		{encodeUsageSession("\xff")}, {encodeUsageSession(" ")}, {encodeUsageSession(" sid")},
		{encodeUsageSession("a\x00b")}, {encodeUsageSession("a\u0085b")}, {encodeUsageSession(maxID + "x")},
		{encodeUsageSession(masked), encodeUsageSession(masked)},
	} {
		c, w := newUsageRequestContext(executionDetailsPath)
		for _, value := range values {
			c.Request.Header.Add("X-CPA-Usage-Session", value)
		}
		h.UsageReports().GetUsageDetails(c)
		if w.Code != http.StatusBadRequest || w.Body.String() != `{"error":"invalid usage session filter"}` {
			t.Fatalf("malformed session header: unexpected status or error payload (status %d)", w.Code)
		}
	}
	for _, query := range []string{"?session_id=", "?execution_filter=%ZZ", "?execution_filter=issues;extra", "?execution_filter=invalid", "?execution_filter=all&execution_filter=issues"} {
		c, w := newUsageRequestContext(executionDetailsPath + query)
		h.UsageReports().GetUsageDetails(c)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("invalid query accepted: %s", query)
		}
	}
	c, w := newUsageRequestContext("/v0/management/usage/summary")
	c.Request.Header.Set("X-CPA-Usage-Session", "%%%")
	h.UsageReports().GetUsageSummary(c)
	if w.Code != http.StatusOK {
		t.Fatal("session filter applied to another endpoint")
	}
}

// A historic snapshot can carry an identifier beyond today's collection
// limit. Preserve the value for display without silently truncating a filter.
func TestUsageDetailsPreserveOversizedImportedID(t *testing.T) {
	h, stats, _ := newUsageHandlerForTest(t)
	id := strings.Repeat("a", maxUsageSessionBytes+1)
	original := usage.NewRequestStatistics()
	original.Record(t.Context(), core.Record{CorrelationIDs: core.CorrelationIDs{SessionID: id}, RequestID: "test-import"})
	stats.MergeSnapshot(original.Snapshot())
	c, w := newUsageRequestContext(executionDetailsPath)
	h.UsageReports().GetUsageDetails(c)
	var page usage.DetailPage
	decodeUsageResponse(t, w, &page)
	if len(page.Items) != 1 || page.Items[0].SessionID != id {
		t.Fatal("changed a historical identifier")
	}
	c, w = newUsageRequestContext(executionDetailsPath)
	c.Request.Header.Set(usageSessionHeader, encodeUsageSession(id))
	h.UsageReports().GetUsageDetails(c)
	if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), id) {
		t.Fatalf("invalid historical filter status %d", w.Code)
	}
}

func TestUsageDetailsExecutionEmptyCapabilities(t *testing.T) {
	h, _, _ := newUsageHandlerForTest(t)
	for _, stats := range []*usage.RequestStatistics{nil, usage.NewRequestStatistics()} {
		h.SetUsageStatistics(stats)
		for _, filter := range []string{"all", "persistent", "updates", "changed", "retried", "issues", "switched", "unreported", "compatibility", "echoed"} {
			c, w := newUsageRequestContext(executionDetailsPath + "?execution_filter=" + filter)
			h.UsageReports().GetUsageDetails(c)
			var page struct {
				Supported bool              `json:"execution_filters_supported"`
				Items     []json.RawMessage `json:"items"`
				Details   []json.RawMessage `json:"details"`
			}
			decodeUsageResponse(t, w, &page)
			if !page.Supported || page.Items == nil || page.Details == nil || len(page.Items)+len(page.Details) != 0 {
				t.Fatalf("%s: missing empty arrays or capability", filter)
			}
		}
	}
}

func TestUsageDetailsExecutionJSONAndImportExport(t *testing.T) {
	h, stats, _ := newUsageHandlerForTest(t)
	importRows := func(payload []byte, added, skipped int) {
		t.Helper()
		c, w := newUsageRequestContext("/v0/management/usage/import")
		c.Request = httptest.NewRequest(http.MethodPost, c.Request.URL.Path, bytes.NewReader(payload))
		h.ImportUsageStatistics(c)
		var result struct{ Added, Skipped int }
		decodeUsageResponse(t, w, &result)
		if result.Added != added || result.Skipped != skipped {
			t.Fatalf("import: got %+v, want %d added/%d skipped", result, added, skipped)
		}
	}
	importRows([]byte(`{"version":1,"usage":{"apis":{"fixture":{"models":{"model":{"details":[
		{"timestamp":"2026-01-01T00:00:00Z","request_id":"legacy","work_mode":"persistent","tokens":{"total_tokens":2}}
	]}}}}}}`), 1, 0)
	stats.Record(t.Context(), core.Record{
		APIKey: "fixture", Model: "model", RequestID: "new", RequestedAt: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		UpstreamTransport: core.TransportSSE, ReasoningEffort: "high",
		Execution: core.ExecutionInfo{ClientEffort: core.EffortHigh, OutboundEffort: core.EffortHigh, EffortSource: core.SourceTopLevel,
			Attempts: 2, Status: core.StatusIncomplete, IncompleteReason: core.IncompleteDeadline},
		Detail: core.Detail{TotalTokens: 4},
	})
	c, w := newUsageRequestContext("/v0/management/usage/export")
	h.UsageReports().ExportUsageStatistics(c)
	if w.Code != http.StatusOK {
		t.Fatal("export failed")
	}
	exported := w.Body.Bytes()
	fresh := usage.NewRequestStatistics()
	h.SetUsageStatistics(fresh)
	importRows(exported, 2, 0)
	importRows(exported, 0, 2)
	if meta := fresh.Meta(); meta.TotalRequests != 2 || meta.TotalTokens != 6 || meta.FailureCount != 0 {
		t.Fatalf("unexpected import totals: %+v", meta)
	}
	c, w = newUsageRequestContext(executionDetailsPath + "?execution_filter=persistent")
	h.UsageReports().GetUsageDetails(c)
	var page struct {
		Items, Details []map[string]any
	}
	decodeUsageResponse(t, w, &page)
	for _, rows := range [][]map[string]any{page.Items, page.Details} {
		if len(rows) != 2 || rows[0]["reasoning_effort"] != "high" || rows[0]["upstream_transport"] != "sse" || rows[1]["work_mode"] != "persistent" {
			t.Fatal("missing top-level fields on mixed-version page")
		}
		e, ok := rows[0]["execution"].(map[string]any)
		if !ok || len(e) != 6 || e["client_effort"] != "high" || e["outbound_effort"] != "high" || e["effort_source"] != "top_level" ||
			e["status"] != "incomplete" || e["incomplete_reason"] != "reasoning_deadline_exceeded" || e["attempts"] != float64(2) {
			t.Fatalf("unexpected execution JSON: %v", e)
		}
		for _, key := range []string{"execution", "upstream_transport", "session_id"} {
			if _, present := rows[1][key]; present {
				t.Fatalf("legacy row gained %s", key)
			}
		}
	}
}

func TestUsageDetailPageEncodingMatchesJSON(t *testing.T) {
	s := usage.NewRequestStatistics()
	for i := range 4 {
		s.Record(t.Context(), core.Record{
			APIKey: "fixture", Model: "model", RequestID: fmt.Sprint(i), ErrorMessage: "\"},\"items\":[<fixture>]\n",
			CorrelationIDs: core.CorrelationIDs{SessionID: "test-会话"}, UpstreamTransport: core.TransportWebSocket,
			Execution: core.ExecutionInfo{Attempts: 2, OutboundEffort: core.EffortLow, ResponseEffort: core.EffortHigh},
		})
	}
	for _, offset := range []int{0, 2, 4} {
		page := s.Details(usage.DetailQuery{Snapshot: "new", Offset: offset, Limit: 2})
		raw, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		var want, got map[string]json.RawMessage
		if err := json.Unmarshal(raw, &want); err != nil {
			t.Fatal(err)
		}
		c, w := newUsageRequestContext(executionDetailsPath)
		writeUsageDetailPage(c, page)
		decodeUsageResponse(t, w, &got)
		if !reflect.DeepEqual(got, want) || w.Header().Get("Content-Type") != "application/json; charset=utf-8" {
			t.Fatalf("detail page differs from standard JSON at offset %d", offset)
		}
	}
}

func BenchmarkUsageDetailsExecutionResponse(b *testing.B) {
	s := usage.NewRequestStatistics()
	for range usage.DefaultDetailsLimit {
		s.Record(b.Context(), core.Record{
			APIKey: "fixture", Model: "model", UpstreamTransport: core.TransportWebSocket,
			Execution: core.ExecutionInfo{
				Attempts: 2, CredentialSwitches: 1, ClientEffort: core.EffortMedium, ClientUpdate: core.EffortHigh,
				OutboundEffort: core.EffortMedium, OutboundUpdate: core.EffortHigh, ResponseEffort: core.EffortMedium,
				EffortSource: core.SourceUpdate, Status: core.StatusIncomplete, IncompleteReason: core.IncompleteTokens,
			},
		})
	}
	page := s.Details(usage.DetailQuery{})
	for _, mode := range []string{"standard", "shared"} {
		b.Run(mode, func(b *testing.B) {
			c, w := newUsageRequestContext(executionDetailsPath)
			b.ReportAllocs()
			for b.Loop() {
				w.Body.Reset()
				if mode == "standard" {
					c.JSON(http.StatusOK, page)
				} else {
					writeUsageDetailPage(c, page)
				}
			}
		})
	}
}

func TestAttemptNamesAreResolvedOnDemand(t *testing.T) {
	h, store, m := newUsageHandlerForTest(t)
	index := registerUsageAuthForTest(t, m, "entry", "sample.json", "codex", "Studio A", "sample@example.invalid")
	registerUsageAuthForTest(t, m, "irrelevant", "other.json", "codex", "Studio B", "other@example.invalid")
	history := new(core.AttemptHistory)
	body := fmt.Sprintf(`[{"number":1,"auth_index":%q,"duration_ms":25,"outcome":"failed","status_code":503},{"number":2,"auth_index":"aaaaaaaaaaaaaaaa","duration_ms":0,"outcome":"success","status_code":200}]`, index)
	if err := json.Unmarshal([]byte(body), history); err != nil {
		t.Fatal(err)
	}
	store.Record(t.Context(), core.Record{RequestID: "trace", Model: "m", Execution: core.ExecutionInfo{Attempts: 2}, AttemptDetails: history})
	c, w := newUsageRequestContext(executionDetailsPath)
	h.UsageReports().GetUsageDetails(c)
	var page usage.DetailPage
	decodeUsageResponse(t, w, &page)
	if len(page.AttemptAuthLabels) != 1 || page.AttemptAuthLabels[index] != "Studio A" || len(page.Items) != 1 || page.Items[0].AttemptDetails.Len() != 2 {
		t.Fatalf("missing alias or steps: %s", w.Body.String())
	}
	if strings.Contains(w.Body.String(), "sample@example.invalid") || strings.Contains(w.Body.String(), "Studio B") {
		t.Fatal("unrelated credential metadata")
	}
	snap, _ := json.Marshal(store.Snapshot())
	if bytes.Contains(snap, []byte("Studio A")) || !bytes.Contains(snap, []byte("attempt_details")) {
		t.Fatal("snapshot label or missing trace")
	}
	store.Record(t.Context(), core.Record{RequestID: "ordinary", Model: "m", Execution: core.ExecutionInfo{Attempts: 1}})
	c, w = newUsageRequestContext(executionDetailsPath + "?limit=1")
	h.UsageReports().GetUsageDetails(c)
	if bytes.Contains(w.Body.Bytes(), []byte("attempt_details")) || bytes.Contains(w.Body.Bytes(), []byte("attempt_auth_labels")) {
		t.Fatal("ordinary request gained a retry trace")
	}
}
