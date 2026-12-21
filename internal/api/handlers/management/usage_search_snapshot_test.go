package management

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageSearchSnapshotExclusions(t *testing.T) {
	const (
		historical = "needle@fixture.invalid"
		route      = "POST /v1/needle"
	)
	for _, tc := range []struct {
		name, term, filter string
		legacy, changeType bool
	}{
		{name: "source becomes a caller", term: "needle"},
		{name: "OAuth becomes an API key", term: "needle", changeType: true},
		{name: "legacy method", term: "post", legacy: true},
		{name: "legacy path", term: "needle", legacy: true},
		{name: "path filter without search", filter: "&request_path=needle", legacy: true},
		{name: "path filter with recorded model", term: "plain", filter: "&request_path=needle", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newUsageIdentityHandler(t, &config.Config{})
			base := time.Date(2026, 10, 4, 13, 0, 0, 0, time.UTC)
			ctx := coreusage.WithRequestMetadata(t.Context(), coreusage.RequestMetadata{
				Method: "POST", Path: "/v1/needle",
			})
			for i, id := range []string{"oldest", "older", "middle"} {
				h.usage.stats.Record(ctx, coreusage.Record{
					APIKey: "fixture-client", Model: "plain", RequestID: id,
					RequestedAt: base.Add(time.Duration(i) * time.Minute),
				})
			}
			// Only the historical fallback matches the first row. The current
			// OAuth email deliberately differs from the recorded one.
			top := coreusage.Record{
				APIKey: "fixture-client", Model: "plain", RequestID: "top", RequestedAt: base.Add(3 * time.Minute),
			}
			var auth *coreauth.Auth
			if tc.legacy {
				top.APIKey = route
			} else {
				top.Source, top.SourceIsAccount = historical, true
				if tc.changeType {
					auth = registerUsageIdentity(t, h, &coreauth.Auth{
						ID: "sample.json", FileName: "sample.json", Provider: "codex",
						Metadata: map[string]any{"email": "current@fixture.invalid"},
					})
					top.AuthIndex = auth.Index
				}
			}
			h.usage.stats.Record(t.Context(), top)
			query := "limit=1" + tc.filter
			first := getSearchDetails(t, h, query, tc.term)
			first.checkRows(t, 4, "top")
			if first.Snapshot == "" || first.NextOffset != 1 {
				t.Fatal("missing continuation")
			}
			next := query + "&offset=1&snapshot=" + first.Snapshot

			// Even a new caller whose masked suffix matches the method is
			// outside the original insertion boundary.
			h.usage.stats.Record(ctx, coreusage.Record{
				APIKey: "new-client-post", Model: "plain", RequestID: "late", RequestedAt: base.Add(4 * time.Minute),
			})
			control := getSearchDetails(t, h, next, tc.term)
			control.checkRows(t, 4, "middle")
			if control.Snapshot != first.Snapshot {
				t.Fatal("an unrelated insertion changed the continuation")
			}

			switch {
			case tc.changeType:
				changed := auth.Clone()
				changed.Metadata = nil
				changed.Attributes = map[string]string{"api_key": "synthetic-key"}
				updated, err := h.authManager.Update(coreauth.WithSkipPersist(t.Context()), changed)
				if err != nil || updated == nil || updated.Index != auth.Index {
					t.Fatal("could not update the synthetic account at the same index")
				}
				if kind, _ := updated.AccountInfo(); kind != "api_key" {
					t.Fatal("expected an API key at the same index")
				}
			case tc.legacy:
				h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{route}}})
			default:
				h.usage.stats.Record(t.Context(), coreusage.Record{
					APIKey: historical, RequestID: "new-caller", RequestedAt: base.Add(5 * time.Minute),
				})
			}
			var headers []string
			if tc.term != "" {
				headers = append(headers, detailSearchHeader(tc.term))
			}
			w := runUsageSearch(t, h, searchDetailsURL+"?"+next, headers...)
			var failure struct {
				Error string `json:"error"`
			}
			if w.Code != http.StatusConflict || json.Unmarshal(w.Body.Bytes(), &failure) != nil || failure.Error != "usage_detail_snapshot_expired" {
				t.Errorf("stale offset returned HTTP %d, want 409 usage_detail_snapshot_expired", w.Code)
			}
			getSearchDetails(t, h, "limit=4"+tc.filter, tc.term).checkRows(t, 4, "late", "middle", "older", "oldest")
		})
	}
}

func TestUsageSearchUnicodeLabelsAndModels(t *testing.T) {
	const caller = "fixture-client"
	h := newUsageIdentityHandler(t, &config.Config{SDKConfig: config.SDKConfig{
		APIKeyGroups: []config.APIKeyGroup{{APIKey: caller, Name: "İSTANBUL"}},
	}})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: caller, Model: "x-Kelvin", RequestID: "row"})
	for _, term := range []string{"İSTANBUL", "istanbul"} {
		getSearchDetails(t, h, "", term).checkRows(t, 1, "row")
		var page searchFacetPage
		readUsageSearch(t, h, searchFacetsURL+"?kind=caller", term, &page)
		if page.Total != 1 || len(page.Items) != 1 {
			t.Fatal("caller label did not match in both details and suggestions")
		}
	}
	for _, term := range []string{"x-Kelvin", "X-KELVIN"} {
		getSearchDetails(t, h, "", term).checkRows(t, 1, "row")
	}
}
