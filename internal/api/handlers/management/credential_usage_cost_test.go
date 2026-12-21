package management

import (
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestCredentialUsageCostConfigField(t *testing.T) {
	const path = "/config/management-ui/credential-usage-cost"
	const original = "port: 8317\r\nmanagement-ui:\r\n  api-key-traffic: false # keep\r\n  future: keep\r\n"
	h, router := configFieldRouter(t, original+configFieldTail, false)
	checkConfig := func(want string) string {
		t.Helper()
		get := configFieldRequest(router, http.MethodGet, "/config", "")
		requireConfigFieldStatus(t, get, http.StatusOK)
		var body struct {
			Supported bool                       `json:"credential-usage-cost-supported"`
			UI        map[string]json.RawMessage `json:"management-ui"`
		}
		decodeUsageResponse(t, get, &body)
		if !body.Supported || string(body.UI["credential-usage-cost"]) != want {
			t.Fatalf("supported=%t management-ui=%s, want credential-usage-cost=%q", body.Supported, body.UI, want)
		}
		return get.Header().Get("ETag")
	}
	tag := checkConfig("")
	for _, value := range []string{"true", "false"} {
		put := configFieldRequest(router, http.MethodPut, path, value, tag)
		requireConfigFieldStatus(t, put, http.StatusOK)
		tag = checkConfig(value)
	}
	saved, err := os.ReadFile(h.settings.path)
	if err != nil || !strings.Contains(string(saved), "credential-usage-cost: false") ||
		!strings.Contains(string(saved), "false # keep") || !strings.Contains(string(saved), "future: keep") ||
		!strings.HasSuffix(string(saved), configFieldTail) {
		t.Fatalf("unexpected saved configuration %q, %v", saved, err)
	}
	reset := configFieldRequest(router, http.MethodDelete, path, "", tag)
	requireConfigFieldStatus(t, reset, http.StatusOK)
	checkConfig("")
}

func newCredentialCostHandler() *Handler {
	return &Handler{authManager: coreauth.NewManager(nil, nil, nil), usage: usageManagement{stats: usage.NewRequestStatistics()}}
}

type credentialCostResponse struct {
	Auths []struct {
		usageAuthSummaryForTest
		Cost json.RawMessage `json:"cost"`
	} `json:"auths"`
	Total int `json:"total"`
}

func requestCredentialCosts(t *testing.T, h *Handler, query string) credentialCostResponse {
	t.Helper()
	ctx, recorder := newUsageRequestContext("/v0/management/usage/auths?" + query)
	h.UsageReports().GetUsageAuthSummaries(ctx)
	var result credentialCostResponse
	decodeUsageResponse(t, recorder, &result)
	return result
}

func TestCredentialUsageCostBatch(t *testing.T) {
	h := newCredentialCostHandler()
	used := registerUsageAuthForTest(t, h.authManager, "used", "used.json", "codex", "Used", "used@example.com")
	unused := registerUsageAuthForTest(t, h.authManager, "unused", "unused.json", "codex", "Unused", "")
	cfg := &config.Config{}
	cfg.ManagementUI.CredentialUsageCost = new(bool)
	cfg.UsagePricing.Models = map[string]config.UsageModelPrice{
		"fixture-paid": {InputPerMillion: 2.5},
		"fixture-free": {},
	}
	if err := h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	record := func(index, model string) {
		h.usage.stats.Record(t.Context(), coreusage.Record{
			AuthIndex: index, Model: model, APIKey: "test", RequestedAt: time.Now().UTC(),
			Detail: coreusage.Detail{InputTokens: 1000, TotalTokens: 1000},
		})
	}
	record(used, "fixture-paid")
	record("free", "fixture-free")
	record("mixed", "fixture-paid")
	record("mixed", "fixture-unknown")
	record("unknown-price", "fixture-unknown")
	record("unrequested", "fixture-paid")

	query := "auth_index=" + used + ",free,mixed,unknown-price," + unused + ",missing," + used
	result := requestCredentialCosts(t, h, query+"&include_cost=true")
	if len(result.Auths) != 5 || result.Auths[0].Email != "used@example.com" || !result.Auths[1].Stale ||
		result.Auths[2].TotalRequests != 2 || result.Auths[4].AuthIndex != unused || result.Auths[4].Cost != nil {
		t.Fatalf("unexpected batch response: %+v", result)
	}
	for i, want := range []struct {
		index  string
		status string
		micros float64
	}{
		{used, "complete", 2500},
		{"free", "complete", 0},
		{"mixed", "partial", 2500},
		{"unknown-price", "unavailable", 0},
	} {
		row := result.Auths[i]
		var cost map[string]any
		if err := json.Unmarshal(row.Cost, &cost); err != nil {
			t.Fatalf("cost for %s: %v", row.AuthIndex, err)
		}
		if row.AuthIndex != want.index || cost["currency"] != "USD" || cost["status"] != want.status ||
			cost["amount_micros"] != want.micros || cost["amount"] != want.micros/1e6 {
			t.Errorf("row %d: %s cost %s, want %+v", i, row.AuthIndex, row.Cost, want)
		}
	}
	if removed := h.usage.stats.SetMemoryRetention(1, 0); removed != 5 {
		t.Fatalf("removed %d details, want 5", removed)
	}
	if after := requestCredentialCosts(t, h, query+"&include_cost=true"); !reflect.DeepEqual(after, result) {
		t.Fatalf("cumulative response changed after detail eviction: before=%+v after=%+v", result, after)
	}
	if h.usage.views.catalog.infos != nil {
		t.Fatal("explicit cost query populated the full auth catalog")
	}
}

func TestCredentialUsageCostRequiresExplicitAllTimeBatch(t *testing.T) {
	h := newCredentialCostHandler()
	enabled := true
	if err := h.SetConfig(&config.Config{ManagementUI: config.ManagementUIConfig{CredentialUsageCost: &enabled}}); err != nil {
		t.Fatal(err)
	}
	index := registerUsageAuthForTest(t, h.authManager, "listed", "listed.json", "codex", "Listed", "")
	now := time.Now().UTC()
	h.usage.stats.Record(t.Context(), coreusage.Record{
		AuthIndex: index, Model: "fixture-unknown", RequestedAt: now,
		Detail: coreusage.Detail{InputTokens: 10, TotalTokens: 10},
	})
	batch := "auth_index=" + index
	for _, suffix := range []string{
		"", "&include_cost=false", "&paged=true",
		"&include_cost=true&from=", "&include_cost=true&to=",
		"&include_cost=true&from=" + now.Add(-time.Hour).Format(time.RFC3339),
		"&include_cost=true&to=" + now.Add(time.Hour).Format(time.RFC3339),
	} {
		result := requestCredentialCosts(t, h, batch+suffix)
		if len(result.Auths) != 1 || result.Auths[0].TotalRequests != 1 || result.Auths[0].Cost != nil {
			t.Errorf("unexpected response for %q: %+v", suffix, result)
		}
	}
	if h.usage.views.catalog.infos != nil {
		t.Fatal("explicit usage queries populated the full auth catalog")
	}
	for _, query := range []string{"include_cost=true", "include_cost=true&auth_index=,,", "include_cost=true&paged=true"} {
		result := requestCredentialCosts(t, h, query)
		if len(result.Auths) != 1 || result.Auths[0].Cost != nil {
			t.Errorf("unexpected response for %q: %+v", query, result)
		}
	}
}

func TestCredentialUsageCostPagedPriceChange(t *testing.T) {
	h := newCredentialCostHandler()
	used := registerUsageAuthForTest(t, h.authManager, "used", "used.json", "codex", "Used", "")
	unused := registerUsageAuthForTest(t, h.authManager, "unused", "unused.json", "codex", "Unused", "")
	h.usage.stats.Record(t.Context(), coreusage.Record{
		AuthIndex: used, Model: "fixture-paid", RequestedAt: time.Now().UTC(),
		Detail: coreusage.Detail{InputTokens: 1000, TotalTokens: 1000},
	})
	query := "auth_index=" + unused + "," + used + "&paged=true&page_size=1&sort_by=total_tokens&sort_order=desc"
	for _, price := range []int64{2, 0} {
		cfg := &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
			"fixture-paid": {InputPerMillion: float64(price)},
		}}}
		if err := h.SetConfig(cfg); err != nil {
			t.Fatal(err)
		}
		plain := requestCredentialCosts(t, h, query)
		if len(plain.Auths) != 1 || plain.Auths[0].Cost != nil {
			t.Fatalf("unexpected legacy response: %+v", plain)
		}
		result := requestCredentialCosts(t, h, query+"&include_cost=true")
		if result.Total != 2 || len(result.Auths) != 1 || result.Auths[0].AuthIndex != used {
			t.Fatalf("unexpected page: %+v", result)
		}
		var cost struct {
			AmountMicros int64  `json:"amount_micros"`
			Status       string `json:"status"`
		}
		if err := json.Unmarshal(result.Auths[0].Cost, &cost); err != nil || cost.Status != "complete" || cost.AmountMicros != price*1000 {
			t.Fatalf("price %d returned cost %s, %v", price, result.Auths[0].Cost, err)
		}
	}
	if h.usage.views.catalog.infos != nil {
		t.Fatal("paged batch populated the full auth catalog")
	}
}
