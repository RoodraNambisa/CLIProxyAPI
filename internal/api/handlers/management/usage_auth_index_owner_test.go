package management

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageAuthIndexOwnerAfterRedaction(t *testing.T) {
	const index, material = "0123456789abcdef", "synthetic-private-cascade"
	m := coreauth.NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	h := &Handler{authManager: m, usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.usage.stats.Record(t.Context(), coreusage.Record{
		AuthIndex: index, APIKey: "fixture-caller", Model: "fixture-model", RequestID: "fixture-request",
	})
	checkSearch := func(term string, want int) {
		t.Helper()
		c, w := newUsageRequestContext("/v0/management/usage/details")
		c.Request.Header.Set("X-CPA-Usage-Search", base64.RawURLEncoding.EncodeToString([]byte(term)))
		h.UsageReports().GetUsageDetails(c)
		var page usage.DetailPage
		if w.Code != http.StatusOK || strings.Contains(w.Body.String(), material) || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatal("invalid or unredacted details response")
		}
		if !page.SearchApplied || page.Total != want {
			t.Fatalf("search applied=%t, matches=%d, want %d", page.SearchApplied, page.Total, want)
		}
	}

	// Warm the cache with a hidden ID, then install an earlier owner.
	var previous string
	for _, row := range []struct{ id, label string }{
		{"z-" + material, "zinnia-team"},
		{"b-visible", "basil-team"},
		{"a-" + material, "aster-team"},
	} {
		_, err := m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{
			ID: row.id, FileName: row.id + ".json", Label: row.label, Provider: "fixture",
			Attributes: map[string]string{"config_usage_index": index},
			Metadata:   map[string]any{"refresh_token": material},
		})
		if err != nil {
			t.Fatal(err)
		}
		direct, ok := h.usageReport().usageAuthInfoByAuthIndex(index)
		if !ok || direct.Label != row.label || h.usageReport().usageAuthInfoByIndex()[index] != direct {
			t.Fatal("single and cached lookups must select the lowest runtime ID")
		}
		checkSearch(row.label, 1)
		checkSearch(material, 0)
		if previous != "" {
			checkSearch(previous, 0)
		}
		previous = row.label
		c, w := newUsageRequestContext("/v0/management/usage/auths")
		h.UsageReports().GetUsageAuthSummaries(c)
		var body struct{ Auths []struct{ Label string } }
		if w.Code != http.StatusOK || strings.Contains(w.Body.String(), material) || json.Unmarshal(w.Body.Bytes(), &body) != nil {
			t.Fatal("invalid or unredacted usage summaries")
		}
		if len(body.Auths) != 1 || body.Auths[0].Label != row.label {
			t.Fatal("unexpected or unredacted index owner in the batch response")
		}
	}
}
