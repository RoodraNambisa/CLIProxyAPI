package management

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageSourceWithheldByCatalog(t *testing.T) {
	const index, caller = "abcde12345678901", "synthetic-caller"
	const secret = "fixture-orchid-leaf"
	const source = "team+" + secret + "@example.invalid"
	m := coreauth.NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	h := &Handler{authManager: m, usage: usageManagement{stats: usage.NewRequestStatistics()}}
	ctx := coreauth.WithSkipPersist(t.Context())
	register := func(id, email, key string) {
		t.Helper()
		_, err := m.Register(ctx, &coreauth.Auth{
			ID: id, Provider: "fixture", Label: "Visible team",
			Attributes: map[string]string{"config_usage_index": index, "api_key": key},
			Metadata:   map[string]any{"email": email},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	register("z-channel", source, secret)
	// Include a record written before the account marker was corrected.
	for _, marked := range []bool{true, false} {
		h.usage.stats.Record(ctx, coreusage.Record{
			APIKey: caller, AuthIndex: index, Model: "fixture-model", Source: source, SourceIsAccount: marked,
		})
	}
	for _, term := range []string{secret, "orchid-leaf", source} {
		if got := catalogSafetyPage(t, h, term, secret).Total; got != 0 {
			t.Fatal("historical source reintroduced protected account text into search")
		}
	}
	t.Run("source suggestions", func(t *testing.T) {
		// A blocked value must not occupy the only slot or contribute to the
		// public count. Also cover a retained caller embedded in another name.
		sibling := "other-auth"
		h.usage.stats.Record(ctx, coreusage.Record{APIKey: caller, AuthIndex: sibling, Source: "visible@example.invalid", Model: "other"})
		h.usage.stats.Record(ctx, coreusage.Record{APIKey: caller, AuthIndex: sibling, Source: "tenant+" + caller + "@example.invalid", Model: "other"})
		defer h.usage.stats.RemoveAuthIndexes([]string{sibling})
		for _, tc := range []struct {
			term  string
			total int
		}{{"", 1}, {"example.invalid", 1}, {"orchid", 0}, {caller, 0}} {
			c, w := newUsageRequestContext("/v0/management/usage/facets?kind=source&limit=1")
			if tc.term != "" {
				c.Request.Header.Set(usageSearchHeader, detailSearchHeader(tc.term))
			}
			h.UsageReports().GetUsageFacets(c)
			var result struct {
				Total   int                 `json:"total"`
				Items   []usage.SourceFacet `json:"items"`
				Applied bool                `json:"search_applied"`
			}
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Total != tc.total ||
				len(result.Items) != tc.total || result.Applied != (tc.term != "") ||
				(tc.total == 1 && result.Items[0].Value != "visible@example.invalid") {
				t.Fatalf("invalid visible source count or value, got status %d and count %d", w.Code, result.Total)
			}
		}
	})
	for _, tc := range []struct{ mode, query, header, value string }{
		{"search", "", usageSearchHeader, "visible team"},
		{"caller", "?caller_id=" + admission.KeyID(caller), "", ""},
		{"exact source", "", usageSourceHeader, source},
		{"unfiltered", "", "", ""},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			c, w := newUsageRequestContext("/v0/management/usage/details" + tc.query)
			if tc.header != "" {
				c.Request.Header.Set(tc.header, detailSearchHeader(tc.value))
			}
			h.UsageReports().GetUsageDetails(c)
			var page usage.DetailPage
			if w.Code != http.StatusOK || strings.Contains(w.Body.String(), secret) || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 2 {
				t.Fatal("protected source returned or rows lost")
			}
			for _, row := range page.Items {
				if !row.SourceMasked || row.SourceIsAccount {
					t.Fatal("withheld source still presented as an account")
				}
			}
		})
	}
	// A visible owner must not re-enable the old marker of a sibling.
	register("a-channel", "safe@example.invalid", "different-key")
	direct, ok := h.usageReport().usageAuthInfoByAuthIndex(index)
	if !ok || !direct.SourceWithheld || direct.ID != "a-channel" || h.usageReport().usageAuthInfoByIndex()[index] != direct {
		t.Fatal("single and cached source policies disagree on shared ownership")
	}
	if page := catalogSafetyPage(t, h, secret, secret); page.Total != 0 {
		t.Fatal("shared index exposed a protected source")
	}
	if page := catalogSafetyPage(t, h, "safe@example.invalid", secret); page.Total != 2 {
		t.Fatal("safe catalog lookup was lost")
	}
}

func TestUsageSourceCannotExposeEmbeddedCallerAfterAccountRemoval(t *testing.T) {
	const key = "fixture-retired-4937"
	h := newDetailSearchHandler()
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: key, Model: "first"})
	h.usage.stats.Record(t.Context(), coreusage.Record{
		APIKey: searchOther, AuthIndex: "removed", SourceIsAccount: true, Model: "second",
		Source: "former+" + key + "@example.invalid",
	})
	for _, term := range []string{key, "former+"} {
		if page := getSearchDetails(t, h, "", term); page.Total != 0 {
			t.Fatal("an account containing a hidden caller was searchable")
		}
	}
	if page := getSearchDetails(t, h, "", "second"); page.Total != 1 {
		t.Fatal("the unrelated model filter no longer finds the detail")
	}
}

func TestUsageSourcePolicyFollowsCatalogRevision(t *testing.T) {
	const marker, source = "synthetic-orchid", "demo+synthetic-orchid@example.invalid"
	m := coreauth.NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	h := &Handler{authManager: m, usage: usageManagement{stats: usage.NewRequestStatistics()}}
	ctx := coreauth.WithSkipPersist(t.Context())
	a, err := m.Register(ctx, &coreauth.Auth{
		ID: "fixture", Provider: "copilot", Metadata: map[string]any{"access_token": "unrelated"},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.usage.stats.Record(ctx, coreusage.Record{
		APIKey: "synthetic-caller", AuthIndex: a.Index, Model: "test-model", Source: source, SourceIsAccount: true,
	})
	// An absent username does not disprove an older account marker.
	if page := catalogSafetyPage(t, h, marker, "unrelated"); page.Total != 1 || page.Items[0].SourceMasked {
		t.Fatal("safe historical account was lost")
	}
	a.Metadata["username"] = source
	a.Metadata["access_token"] = marker
	if _, errUpdate := m.Update(ctx, a); errUpdate != nil {
		t.Fatal(errUpdate)
	}
	if page := catalogSafetyPage(t, h, marker, marker); page.Total != 0 {
		t.Fatal("cached account evidence survived a newly withheld source")
	}
}
