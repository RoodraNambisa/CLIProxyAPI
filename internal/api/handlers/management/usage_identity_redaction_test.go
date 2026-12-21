package management

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageIdentityRedactorInputs(t *testing.T) {
	const route = "POST /v1/responses"
	cfg := &config.Config{}
	cfg.APIKeys = []string{"fixture-key", "  甲  "}
	cfg.APIKeyGroups = []config.APIKeyGroup{{APIKey: "fixture-key-long"}}
	h := newUsageIdentityHandler(t, cfg)
	at := time.Now().UTC().Add(-time.Hour)
	for i, key := range []string{"archived-lily", "retained-rose", "auxiliary-willow", route} {
		h.usage.stats.Record(t.Context(), coreusage.Record{
			RequestedAt: at.Add(time.Duration(i) * time.Minute), APIKey: key, Model: "model", Auxiliary: i == 2,
		})
	}
	h.usage.stats.SetMemoryRetention(3, 0)
	r, err := h.usageReport().usageIdentityRedactor(t.Context(), h.usage.stats)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"fixture-key", "甲", "fixture-key-long", "archived-lily", "retained-rose", "auxiliary-willow"} {
		if !r.contains("prefix-" + key + "-suffix") {
			t.Error("missed embedded caller material")
		}
	}
	if r.contains(route) || r.contains("fixture … team") || (*usageIdentityRedactor)(nil).contains("safe") {
		t.Fatal("safe metadata was withheld")
	}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{route}}})
	if next, err := h.usageReport().usageIdentityRedactor(t.Context(), nil); err != nil || !next.contains("prefix "+route) {
		t.Fatal("configured route-like key was not protected")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := h.usageReport().usageIdentityRedactor(ctx, h.usage.stats); !errors.Is(err, context.Canceled) {
		t.Fatal("caller matcher ignored cancellation")
	}
}

func TestUsageIdentityRedactionAcrossCatalogAndRetries(t *testing.T) {
	const key = "synthetic-private-garden"
	h := newUsageIdentityHandler(t, &config.Config{})
	a := registerUsageIdentity(t, h, &coreauth.Auth{
		ID: "id-" + key, FileName: "prefix-" + key + ".json", Provider: "fixture",
		Label: "team-" + key, Metadata: map[string]any{"email": "user+" + key + "@example.invalid"},
		Attributes: map[string]string{"config_id": "config/" + key, "config_parent_id": "visible-channel", "config_parent_name": "parent-" + key},
	})
	var history coreusage.AttemptHistory
	if err := json.Unmarshal([]byte(`[{"number":1,"auth_index":"`+a.Index+`","outcome":"failed"},{"number":2,"auth_index":"aaaaaaaaaaaaaaaa","outcome":"success"}]`), &history); err != nil {
		t.Fatal(err)
	}
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: "another-caller", AuthIndex: "aaaaaaaaaaaaaaaa", Model: "fixture-model", AttemptDetails: &history})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: "another-caller", AuthIndex: a.Index, Source: "user+" + key + "@example.invalid", SourceIsAccount: true, Model: "fixture-model"})

	search := func(want int) {
		t.Helper()
		c, w := newUsageRequestContext("/usage/auths?paged=true")
		c.Request.Header.Set(usageSearchHeader, detailSearchHeader("private-garden"))
		h.UsageReports().GetUsageAuthSummaries(c)
		var page struct{ Total int }
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil || page.Total != want ||
			want == 0 && strings.Contains(w.Body.String(), key) {
			t.Fatalf("credential search returned %d entries, want %d", page.Total, want)
		}
	}
	search(1)
	// Only the key configuration changes. Both catalog caches are warm.
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{key}}})
	search(0)
	for _, term := range []string{key, "private-garden"} {
		if page := readUsageIdentityPage(t, h, term, nil); page.Total != 0 {
			t.Error("protected field matched a request or retry")
		}
	}
	for _, tc := range []struct {
		name, target string
		handle       func(*gin.Context)
	}{
		{"list", "/usage/auths", h.UsageReports().GetUsageAuthSummaries},
		{"indexes", "/usage/auths?auth_index=" + a.Index, h.UsageReports().GetUsageAuthSummaries},
		{"one", "/usage/auths/" + a.Index, h.UsageReports().GetUsageAuthSummary},
		{"models", "/usage/auths/" + a.Index + "/models", h.UsageReports().GetUsageAuthModelSummaries},
		{"retry", "/usage/details", h.UsageReports().GetUsageDetails},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, w := newUsageRequestContext(tc.target)
			c.Params = gin.Params{{Key: "auth_index", Value: a.Index}}
			tc.handle(c)
			if w.Code != http.StatusOK || strings.Contains(w.Body.String(), key) || !strings.Contains(w.Body.String(), a.Index) {
				t.Error("caller material leaked or the real credential index was lost")
			}
		})
	}
	page := catalogSafetyPage(t, h, "visible-channel", key)
	if page.Total != 2 || len(page.AttemptAuthLabels) != 0 {
		t.Fatal("safe retry lookup lost or protected fallback name exposed")
	}
	// Do not overwrite the manager's immutable catalog when projecting a response.
	h.settings.published.Store(&config.Config{})
	search(1)
	if page := readUsageIdentityPage(t, h, "private-garden", nil); page.Total != 2 || page.AttemptAuthLabels[a.Index] != a.Label {
		t.Fatal("private projection mutated the underlying credential")
	}
}

func TestUsageIdentityRedactionOnOrdinaryDetails(t *testing.T) {
	const key = "synthetic-private-orchid"
	const upstream = "synthetic-upstream-saffron"
	const routeKey = "POST /synthetic-key"
	const route = "POST /v1/responses"
	cfg := &config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{key, routeKey}}}
	h := newUsageIdentityHandler(t, cfg)
	for _, api := range []string{key, routeKey, route} {
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: api, Model: "sample", Source: api})
	}
	a := registerUsageIdentity(t, h, &coreauth.Auth{
		ID: "upstream", Provider: "fixture", Attributes: map[string]string{"api_key": upstream},
	})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: key, Model: "upstream-model", Source: upstream, AuthIndex: a.Index})
	c, w := newUsageRequestContext("/usage/details")
	h.UsageReports().GetUsageDetails(c)
	var page searchDetailPage
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 4 ||
		strings.Contains(w.Body.String(), key) || strings.Contains(w.Body.String(), routeKey) || strings.Contains(w.Body.String(), upstream) {
		t.Fatal("ordinary details exposed a caller or lost rows")
	}
	seenRoute := false
	for _, row := range page.Items {
		if row.API == route {
			seenRoute = true
			continue
		}
		if !row.SourceMasked || (row.Source != row.API && row.Source != "••••") || row.Path != "" {
			t.Fatal("masked caller was reinterpreted as a source or request path")
		}
	}
	if !seenRoute {
		t.Fatal("the legacy route was lost")
	}
}

func TestUsageIdentityRedactionDCARetry(t *testing.T) {
	const token = "dca:synthetic-fixture-orchid"
	h := newUsageIdentityHandler(t, &config.Config{})
	file := &coreauth.Auth{ID: "visible.json", Metadata: map[string]any{
		"type": "meta", "auth_kind": "oauth", "access_token": "minted-fixture",
		"dca_token": token, "label": "team-" + token,
	}}
	if err := coreauth.ApplyFileAuthProjection(file, coreauth.FileAuthProjectionOptions{}); err != nil {
		t.Fatal(err)
	}
	a := registerUsageIdentity(t, h, file)
	var history coreusage.AttemptHistory
	if err := json.Unmarshal([]byte(`[{"number":1,"auth_index":"`+a.Index+`","outcome":"failed"},{"number":2,"auth_index":"aaaaaaaaaaaaaaaa","outcome":"success"}]`), &history); err != nil {
		t.Fatal(err)
	}
	h.usage.stats.Record(t.Context(), coreusage.Record{
		APIKey: "synthetic-client", Model: "fixture", AuthIndex: "aaaaaaaaaaaaaaaa", AttemptDetails: &history,
	})
	if got := catalogSafetyPage(t, h, "fixture-orchid", token); got.Total != 0 {
		t.Fatal("retry matched protected DCA material")
	}
	if got := catalogSafetyPage(t, h, a.Index, token); got.Total != 1 || got.AttemptAuthLabels[a.Index] != file.ID {
		t.Fatal("retry did not retain the safe filename fallback")
	}
}
