package management

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageCandidateSearchApplied(t *testing.T) {
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	for _, suffix := range []string{"a7d2", "b8e3"} {
		h.usage.stats.Record(t.Context(), coreusage.Record{
			APIKey: "fixture-" + suffix, AuthIndex: "index-" + suffix, Source: "source-" + suffix,
		})
	}
	for _, tc := range []struct {
		name, target, rows string
		handle             func(*gin.Context)
	}{
		{"auth", "/usage/auths?paged=true", "auths", h.UsageReports().GetUsageAuthSummaries},
		{"caller", "/usage/facets?kind=caller", "items", h.UsageReports().GetUsageFacets},
		{"source", "/usage/facets?kind=source", "items", h.UsageReports().GetUsageFacets},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(target, term string, status, count int, applied bool) {
				t.Helper()
				c, w := newUsageRequestContext(target)
				if term != "" {
					encoded := base64.RawURLEncoding.EncodeToString([]byte(term))
					c.Request.Header.Set("X-CPA-Usage-Search", encoded)
				}
				tc.handle(c)
				var page map[string]json.RawMessage
				if w.Code != status || json.Unmarshal(w.Body.Bytes(), &page) != nil {
					t.Fatalf("expected JSON status %d, got %d", status, w.Code)
				}
				if term != "" && (strings.Contains(w.Body.String(), term) ||
					strings.Contains(w.Body.String(), c.GetHeader("X-CPA-Usage-Search"))) {
					t.Fatal("candidate response echoed search input")
				}
				flag, present := page["search_applied"]
				if present != applied || present && string(flag) != "true" {
					t.Fatalf("unexpected search acknowledgement, want present=%t", applied)
				}
				if status != http.StatusOK {
					return
				}
				var rows []json.RawMessage
				if json.Unmarshal(page[tc.rows], &rows) != nil || rows == nil || len(rows) != count {
					t.Fatalf("expected %d candidates", count)
				}
				if applied && w.Header().Get("Cache-Control") != "no-store" {
					t.Fatal("private search response must not be cached")
				}
			}

			// Keep the same handler and search term to exercise cached auth rows in both directions.
			check(tc.target, "A7D2", http.StatusOK, 1, true)
			if tc.name != "caller" {
				check(tc.target+"&q=A7D2", "", http.StatusOK, 1, false)
				check(tc.target, "A7D2", http.StatusOK, 1, true)
			}
			check(tc.target, "", http.StatusOK, 2, false)
			check(tc.target, "unmatched@example.invalid", http.StatusOK, 0, true)
			check(tc.target+"&q=legacy", "private@example.invalid", http.StatusBadRequest, 0, false)
			if tc.name == "auth" {
				check("/usage/auths", "unmatched@example.invalid", http.StatusOK, 2, false)
			}
		})
	}
}
