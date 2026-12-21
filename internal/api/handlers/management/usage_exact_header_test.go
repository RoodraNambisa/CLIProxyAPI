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
