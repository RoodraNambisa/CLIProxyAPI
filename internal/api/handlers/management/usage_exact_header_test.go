package management

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageSearchExactHeader(t *testing.T) {
	h := newDetailSearchHandler()
	const id = "Legacy.32:AA"
	for _, value := range []string{id, strings.ToLower(id), "different"} {
		h.usage.stats.Record(t.Context(), coreusage.Record{Model: "fixture", APIKey: searchCaller, RequestID: value})
	}
	encoded := detailSearchHeader(id)
	if util.MaskSensitiveHeaderValue(usageRequestIDHeader, encoded) != "[REDACTED]" {
		t.Fatal("unmasked request ID header")
	}
	for _, tc := range []struct {
		name, query string
		headers     []string
		want        int
	}{
		{"header", "", []string{encoded}, 1},
		{"legacy", "?request_id=" + id, nil, 1},
		{"without", "", nil, 3},
		{"unknown", "", []string{detailSearchHeader("missing")}, 0},
		{"invalid", "", []string{"*"}, -1},
		{"duplicate", "", []string{encoded, encoded}, -1},
		{"conflict", "?request_id=" + id, []string{encoded}, -1},
		{"empty", "", []string{""}, -1},
		{"embedded whitespace", "", []string{detailSearchHeader("x y")}, -1},
		{"oversized", "", []string{detailSearchHeader(strings.Repeat("x", 129))}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, w := newUsageRequestContext(searchDetailsURL + tc.query)
			for _, v := range tc.headers {
				c.Request.Header.Add(usageRequestIDHeader, v)
			}
			h.UsageReports().GetUsageDetails(c)
			if tc.want < 0 {
				if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), encoded) {
					t.Fatal("invalid ID did not fail closed")
				}
				return
			}
			var p usage.DetailPage
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &p) != nil || len(p.Items) != tc.want || !p.RequestIDHeaderSupported || p.RequestIDHeaderApplied != (len(tc.headers) > 0) {
				t.Fatalf("unexpected result status %d, rows %d", w.Code, len(p.Items))
			}
			if tc.want == 1 && p.Items[0].RequestID != id {
				t.Fatal("case-sensitive exact ID not preserved")
			}
		})
	}
}

func TestUsageClientIPHeader(t *testing.T) {
	h := newDetailSearchHandler()
	const ip = "2001:db8::1"
	for _, addr := range []string{ip, "2001:db8::10", "192.0.2.1", ""} {
		ctx := coreusage.WithRequestMetadata(t.Context(), coreusage.RequestMetadata{ClientIP: addr})
		h.usage.stats.Record(ctx, coreusage.Record{Model: "fixture", APIKey: searchCaller})
	}
	v6 := detailSearchHeader("2001:0DB8:0::1")
	if util.MaskSensitiveHeaderValue(usageClientIPHeader, v6) != "[REDACTED]" {
		t.Fatal("unmasked IP filter")
	}
	for _, tc := range []struct {
		name, query string
		values      []string
		want        string
		valid       bool
	}{
		{"exact", "", []string{v6}, ip, true},
		{"mapped", "", []string{detailSearchHeader("::ffff:192.0.2.1")}, "192.0.2.1", true},
		{"query", "?client_ip=192.0.2.1", nil, "192.0.2.1", true},
		{"no match", "", []string{detailSearchHeader("192.0.2.33")}, "", true},
		{"duplicate", "", []string{v6, v6}, "", false},
		{"both", "?client_ip=", []string{v6}, "", false},
		{"empty", "", []string{""}, "", false},
		{"encoding", "", []string{"*"}, "", false},
		{"address", "", []string{detailSearchHeader("192.0.2.1:80")}, "", false},
		{"zone", "", []string{detailSearchHeader("fe80::1%test")}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, w := newUsageRequestContext(searchDetailsURL + tc.query)
			c.Request.Header.Set(usageSearchHeader, detailSearchHeader("fixture"))
			for _, v := range tc.values {
				c.Request.Header.Add(usageClientIPHeader, v)
			}
			h.UsageReports().GetUsageDetails(c)
			if !tc.valid {
				if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), v6) {
					t.Fatalf("invalid IP header, status %d", w.Code)
				}
				return
			}
			var page usage.DetailPage
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil ||
				!page.SearchApplied || !page.ClientIPHeaderSupported || page.ClientIPHeaderApplied != (len(tc.values) > 0) {
				t.Fatalf("missing filter evidence, status %d", w.Code)
			}
			if tc.want == "" && len(page.Items) != 0 || tc.want != "" && (len(page.Items) != 1 || page.Items[0].ClientIP != tc.want) {
				t.Fatalf("unexpected exact match, rows %d", len(page.Items))
			}
		})
	}
}
