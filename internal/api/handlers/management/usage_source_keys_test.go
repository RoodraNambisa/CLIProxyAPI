package management

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageSourceProtectsUpstreamKeyAcrossIndexes(t *testing.T) {
	const key = "fixture-leaf@example.invalid"
	const caller = "synthetic-client"
	for _, shared := range []bool{false, true} {
		name := "retired account"
		if shared {
			name = "OAuth owner and key sibling"
		}
		t.Run(name, func(t *testing.T) {
			h := newUsageIdentityHandler(t, &config.Config{})
			owner := registerUsageIdentity(t, h, &coreauth.Auth{
				ID: "a-first.json", FileName: "a-first.json", Provider: "codex",
				Metadata: map[string]any{"email": "visible@example.invalid"},
			})
			attrs := map[string]string{"api_key": key}
			if shared {
				attrs["config_usage_index"] = owner.Index
			}
			// Warm the directory before installing the key. The first entry
			// must keep its identity even when it shares an index.
			_ = h.usageReport().usageAuthInfoByIndex()
			channel := registerUsageIdentity(t, h, &coreauth.Auth{
				ID: "z-channel", Provider: "fixture", Label: "Sunset", Attributes: attrs,
			})
			if shared {
				info, ok := h.usageReport().usageAuthInfoByAuthIndex(owner.Index)
				if channel.Index != owner.Index || !ok || info.ID != owner.ID ||
					info != h.usageReport().usageAuthInfoByIndex()[owner.Index] || !info.SourceWithheld {
					t.Error("direct and cached lookups must protect a shared index without replacing its owner")
				}
			}
			// A previous reporter may have marked an email-shaped key as
			// an account. The other row is the current upstream key itself.
			oldIndex := "0000000000000001"
			if shared {
				oldIndex = owner.Index
			}
			for i, index := range []string{oldIndex, channel.Index} {
				h.usage.stats.Record(t.Context(), coreusage.Record{
					APIKey: caller, AuthIndex: index, Model: "sample-model", Source: key, SourceIsAccount: i == 0,
				})
			}
			for _, term := range []string{"fixture-leaf", key} {
				if page := readUsageIdentityPage(t, h, term, nil); page.Total != 0 {
					t.Error("a protected source admitted a historical search result")
				}
			}
			var choices searchFacetPage
			readUsageSearch(t, h, searchFacetsURL+"?kind=source", "", &choices)
			if choices.Total != 0 || len(choices.Items) != 0 {
				t.Error("a protected source reached the picker")
			}
			for _, mode := range []struct{ name, query, header, value string }{
				{"ordinary", "", "", ""},
				{"search", "", usageSearchHeader, "sample-model"},
				{"caller", "?caller_id=" + admission.KeyID(caller), "", ""},
				{"exact", "", usageSourceHeader, key},
			} {
				t.Run(mode.name, func(t *testing.T) {
					c, w := newUsageRequestContext(searchDetailsURL + mode.query)
					if mode.header != "" {
						c.Request.Header.Set(mode.header, detailSearchHeader(mode.value))
					}
					h.UsageReports().GetUsageDetails(c)
					var page usage.DetailPage
					if w.Code != http.StatusOK || strings.Contains(w.Body.String(), key) ||
						json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 2 {
						t.Fatal("protected value returned or rows lost")
					}
					for _, row := range page.Items {
						if !row.SourceMasked || row.SourceIsAccount {
							t.Fatal("source can be reused as a filter or account")
						}
					}
				})
			}
			if shared && readUsageIdentityPage(t, h, "visible@example.invalid", nil).Total != 2 {
				t.Error("safe owner identity stopped matching")
			}
		})
	}
}

func TestUsageSourceKeyRotationAndDisplayNames(t *testing.T) {
	const source = "shared-team@example.invalid"
	h := newUsageIdentityHandler(t, &config.Config{})
	a := registerUsageIdentity(t, h, &coreauth.Auth{
		ID: "channel", Provider: "fixture", Label: source,
		Attributes: map[string]string{"api_key": "unrelated", "config_usage_index": "abcdef0123456789"},
	})
	h.usage.stats.Record(t.Context(), coreusage.Record{
		APIKey: "fixture-client", Model: "model", AuthIndex: "retired", Source: source, SourceIsAccount: true,
	})
	registerUsageIdentity(t, h, &coreauth.Auth{
		ID: "sibling.json", Provider: "codex", Metadata: map[string]any{"email": source},
	})
	check := func(visible bool) {
		t.Helper()
		page := readUsageIdentityPage(t, h, "shared-team", nil)
		var choices searchFacetPage
		readUsageSearch(t, h, searchFacetsURL+"?kind=source", "shared-team", &choices)
		rows := getSearchDetails(t, h, "", "")
		if (page.Total == 1) != visible || (choices.Total == 1) != visible ||
			len(rows.Items) != 1 || rows.Items[0].SourceMasked == visible || (rows.Items[0].Source == source) != visible {
			t.Errorf("wrong visibility for historical source, expected visible=%t", visible)
		}
		c, w := newUsageRequestContext("/usage/auths?paged=true")
		c.Request.Header.Set(usageSearchHeader, detailSearchHeader("shared-team"))
		h.UsageReports().GetUsageAuthSummaries(c)
		var result struct{ Total int }
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil ||
			(result.Total > 0) != visible || strings.Contains(w.Body.String(), source) != visible {
			t.Errorf("wrong visibility for cached credential, expected visible=%t", visible)
		}
	}
	check(true)
	// Keep every public field fixed during rotation. Only a real key match
	// can suppress the historical account, not a shared name or substring.
	a.Label = "stable label"
	for _, value := range []string{"shared-team", source, "new-key"} {
		a.Attributes["api_key"] = value
		if _, err := h.authManager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
		check(value != source)
	}
}
