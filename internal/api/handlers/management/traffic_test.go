package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestTrafficBatchUsesOpaqueIDsAndCapsRequests(t *testing.T) {
	m := coreauth.NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	m.SetConfig(&config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{"private-test-key"}}})
	lease, err := m.TrafficController().Acquire(t.Context(), "private-test-key", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	h := &Handler{authManager: m}
	ctx, w := newUsagePricingRequest(http.MethodPost, fmt.Sprintf(`{"ids":[%q]}`, admission.KeyID("private-test-key")))
	h.GetKeyTraffic(ctx)
	if w.Code != 200 || strings.Contains(w.Body.String(), "private-test-key") || !strings.Contains(w.Body.String(), `"active":1`) {
		t.Fatalf("unsafe/incomplete snapshot: %s", w.Body.String())
	}
	ids := make([]string, 201)
	body, _ := json.Marshal(map[string]any{"ids": ids})
	ctx, w = newUsagePricingRequest(http.MethodPost, string(body))
	h.GetCredentialTraffic(ctx)
	if w.Code != 400 {
		t.Fatalf("unbounded batch: %d", w.Code)
	}
}

func TestCredentialTrafficQuotaVersionBounds(t *testing.T) {
	m := coreauth.NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	h := &Handler{authManager: m}
	versions := map[string]string{}
	for i := range 201 {
		versions[fmt.Sprint(i)] = "1"
	}
	for _, invalid := range []map[string]string{versions, {strings.Repeat("a", 257): "1"}, {"index": strings.Repeat("1", 65)}} {
		body, err := json.Marshal(map[string]any{"ids": []string{"index"}, "quota_versions": invalid})
		if err != nil {
			t.Fatal(err)
		}
		ctx, w := newUsagePricingRequest(http.MethodPost, string(body))
		h.GetCredentialTraffic(ctx)
		if w.Code != 400 || !strings.Contains(w.Body.String(), "traffic_invalid_batch") {
			t.Fatal("accepted out-of-bounds quota versions")
		}
	}
}

func TestAuthFileLimitSummaryIncludesConcurrencyWithoutTraffic(t *testing.T) {
	rpm, concurrency := 20, 3
	cfg := &config.Config{Routing: config.RoutingConfig{PriorityOverrides: []config.RoutingPriorityOverride{{
		Priority: 5, PerAuthRequestLimit: &rpm, PerAuthConcurrency: &concurrency,
	}}}}
	m := coreauth.NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	m.SetConfig(cfg)
	h := NewHandlerWithoutConfigFilePath(cfg, m)
	a := &coreauth.Auth{ID: "idle", Provider: "codex", Status: coreauth.StatusActive,
		Attributes: map[string]string{"runtime_only": "true", "priority": "5"}}
	entry := h.credentialView().buildAuthFileEntry(a)
	if entry == nil {
		t.Fatal("missing idle credential")
	}
	summary, ok := entry["request_limit"].(coreauth.RequestLimitSummary)
	if !ok || summary.Limit != 20 || summary.Source != "priority" ||
		summary.ConcurrencyLimit != 3 || summary.ConcurrencySource != "priority" {
		t.Fatalf("incomplete configured limits: %+v", entry["request_limit"])
	}
}
func TestTrafficOverviewBoundsPointsAndValidatesWindow(t *testing.T) {
	m := coreauth.NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	h := &Handler{authManager: m}
	ctx, w := newUsagePricingRequest(http.MethodGet, "")
	ctx.Request.URL.RawQuery = "window_minutes=1440&basis=completed"
	h.GetTraffic(ctx)
	var result admission.Overview
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || w.Code != 200 || len(result.Items) > 1200 || result.StartedAt.IsZero() {
		t.Fatalf("bad overview: %d", w.Code)
	}
	for _, query := range []string{"window_minutes=0", "window_minutes=1441", "basis=upstream", "mode=invalid"} {
		ctx, w = newUsagePricingRequest(http.MethodGet, "")
		ctx.Request.URL.RawQuery = query
		h.GetTraffic(ctx)
		if w.Code != 400 {
			t.Fatalf("accepted %s", query)
		}
	}
	if result.AsOf.After(time.Now().Add(time.Second)) {
		t.Fatal("future snapshot")
	}
}
func TestPatchKeyAdmissionRetainsUnrelatedAccessFields(t *testing.T) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{"fixture"}, APIKeyGroups: []config.APIKeyGroup{{APIKey: "fixture", Name: "named", Providers: []string{"codex"}}}}}
	h := &Handler{settings: configurationStore{draft: cfg, path: writeTestConfigFile(t)}}
	ctx, w := newUsagePricingRequest(http.MethodPatch, `{"api-key":"fixture","concurrency-limit":2,"rpm-limit":10,"queue":{"enabled":true,"max-waiting":3,"wait-timeout-seconds":0}}`)
	h.PatchAPIKeyGroups(ctx)
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	group := h.settings.draft.APIKeyGroups[0]
	if group.Name != "named" || len(group.Providers) != 1 || group.ConcurrencyLimit != 2 || group.RPMLimit != 10 || !group.Queue.Enabled {
		t.Fatalf("lost config: %+v", group)
	}
	ctx, w = newUsagePricingRequest(http.MethodPatch, `{"api-key":"fixture","concurrency-limit":-1}`)
	h.PatchAPIKeyGroups(ctx)
	if w.Code != 400 || h.settings.draft.APIKeyGroups[0].ConcurrencyLimit != 2 {
		t.Fatal("invalid config mutated active limits")
	}
}

func TestTrafficReadErrorContract(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	defer manager.TrafficController().Close()
	for _, tc := range []struct {
		name, query, body, code, legacy string
		unavailable                     bool
	}{
		{"window", "window_minutes=0", "", "traffic_invalid_window", "window_minutes must be 1–1440", false},
		{"basis", "basis=other", "", "traffic_invalid_query", "invalid traffic query", false},
		{"invalid body", "", "{", "traffic_invalid_batch", "provide at most 200 ids", false},
		{"long ID", "", `{"ids":["` + strings.Repeat("界", 86) + `"]}`, "traffic_invalid_id", "invalid traffic id", false},
		{"overview unavailable", "", "", "traffic_unavailable", "auth manager unavailable", true},
		{"batch unavailable", "", `{"ids":[]}`, "traffic_unavailable", "auth manager unavailable", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{authManager: manager}
			want := http.StatusBadRequest
			if tc.unavailable {
				h.authManager = nil
				want = http.StatusServiceUnavailable
			}
			method := http.MethodGet
			if tc.body != "" {
				method = http.MethodPost
			}
			c, w := newUsagePricingRequest(method, tc.body)
			if method == http.MethodGet {
				c.Request.URL.RawQuery = tc.query
				h.GetTraffic(c)
			} else {
				h.GetKeyTraffic(c)
			}
			var result map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if w.Code != want || w.Header().Get("Cache-Control") != "no-store" ||
				result["error"] != tc.legacy || result["message"] != tc.legacy ||
				result["code"] != tc.code || result["retryable"] != tc.unavailable {
				t.Fatalf("got %d %s", w.Code, w.Body.String())
			}
		})
	}
}
