package management

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func catalogSafetyPage(t *testing.T, h *Handler, term, forbidden string) usage.DetailPage {
	t.Helper()
	c, rec := newUsageRequestContext("/v0/management/usage/details")
	c.Request.Header.Set("X-CPA-Usage-Search", base64.RawURLEncoding.EncodeToString([]byte(term)))
	h.UsageReports().GetUsageDetails(c)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), forbidden) {
		t.Fatal("unexpected status or private value in the detail response")
	}
	var page usage.DetailPage
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil || !page.SearchApplied {
		t.Fatal("missing search result")
	}
	return page
}

func TestUsageCatalogSafetyCredentialAndRetryLabels(t *testing.T) {
	const key = "fixture-orchid-private-7788"
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}, authManager: coreauth.NewManager(nil, nil, nil)}
	t.Cleanup(h.authManager.TrafficController().Close)
	ctx := coreauth.WithSkipPersist(t.Context())
	auth, err := h.authManager.Register(ctx, &coreauth.Auth{
		ID: "catalog-retry", Provider: "fixture", Label: "Team " + key, FileName: key + ".json",
		Attributes: map[string]string{
			"api_key": key, "config_id": "groups/" + key,
			"config_parent_id": "tenant-emerald", "config_parent_name": "Parent " + key,
		},
	})
	if err != nil || auth == nil || auth.Index == "" {
		t.Fatal("failed to register synthetic credential")
	}
	var attempts coreusage.AttemptHistory
	raw := `[{"number":1,"auth_index":"` + auth.Index + `","outcome":"failed"},{"number":2,"auth_index":"aaaaaaaaaaaaaaaa","outcome":"success"}]`
	if err := json.Unmarshal([]byte(raw), &attempts); err != nil || attempts.Len() != 2 {
		t.Fatal("invalid synthetic history")
	}
	h.usage.stats.Record(t.Context(), coreusage.Record{
		Model: "retry-model", APIKey: "fixture-caller", AuthIndex: "aaaaaaaaaaaaaaaa", AttemptDetails: &attempts,
	})
	if page := catalogSafetyPage(t, h, "orchid-private", key); page.Total != 0 {
		t.Fatal("search matched a secret copied into the credential catalog")
	}
	for _, term := range []string{auth.Index, "retry-model", "tenant-emerald"} {
		page := catalogSafetyPage(t, h, term, key)
		if page.Total != 1 || page.AttemptAuthLabels[auth.Index] != "" {
			t.Fatal("expected a searchable retry with no unsafe label or filename fallback")
		}
	}
	auth.Label = "Visible channel"
	if _, err := h.authManager.Update(ctx, auth); err != nil {
		t.Fatal(err)
	}
	page := catalogSafetyPage(t, h, "visible channel", key)
	if page.Total != 1 || page.AttemptAuthLabels[auth.Index] != auth.Label {
		t.Fatal("a safe label change did not reach the search and retry views")
	}
}

func TestUsageCatalogSafetyAuxiliaryCaller(t *testing.T) {
	const aux, active = "fixture-saffron-private@example.invalid", "fixture-current-alid"
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.usage.stats.Record(t.Context(), coreusage.Record{
		APIKey: aux, Source: aux, Model: "aux-model", Auxiliary: true,
	})
	// Account-shaped text on another row must still be treated as a known key.
	h.usage.stats.Record(t.Context(), coreusage.Record{
		APIKey: active, Source: aux, SourceIsAccount: true, Model: "primary-model",
	})
	labels, err := h.usageReport().usageCallerLabelsContext(t.Context(), h.usage.stats)
	if err != nil || labels[aux] != "••••alid" || labels[active] != "••••alid" {
		t.Fatal("expected masked labels without a phantom caller collision")
	}
	if page := catalogSafetyPage(t, h, "saffron-private", aux); page.Total != 0 {
		t.Fatal("raw auxiliary key matched search")
	}
	page := catalogSafetyPage(t, h, "-model", aux)
	if len(page.Items) != 2 {
		t.Fatal("missing retained details")
	}
	for _, row := range page.Items {
		if row.Source != labels[aux] || !row.SourceMasked {
			t.Fatal("auxiliary key returned as an account source")
		}
	}
	facets := requestCallerFacets(t, h, usage.TimeRange{}, "", 100)
	if facets.Total != 1 || len(facets.Items) != 1 || facets.Items[0].Value != admission.KeyID(active) || facets.Items[0].TotalRequests != 1 {
		t.Fatal("auxiliary usage changed caller counts")
	}
	if got := requestCallerFacets(t, h, usage.TimeRange{}, admission.KeyID(aux), 100); got.Total != 0 {
		t.Fatal("an auxiliary-only key was suggested as a caller")
	}
}
