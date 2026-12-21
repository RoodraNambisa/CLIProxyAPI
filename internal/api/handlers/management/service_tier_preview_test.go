package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func requestTierPreview(t *testing.T, h *Handler, body string, status int) serviceTierPreviewResponse {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v0/management/routing/service-tier-preview", strings.NewReader(body))
	h.PreviewServiceTier(c)
	if strings.Contains(w.Body.String(), "private-fixture") {
		t.Fatal("preview disclosed private data")
	}
	if w.Code != status || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected status %d and no-store, got %d %v %s", status, w.Code, w.Header(), w.Body)
	}
	var result serviceTierPreviewResponse
	if status != http.StatusOK {
		issue := gjson.ParseBytes(w.Body.Bytes())
		if issue.Get("error").String() == "" || issue.Get("error").String() != issue.Get("message").String() ||
			!strings.HasPrefix(issue.Get("code").String(), "tier_preview_") ||
			!issue.Get("retryable").Exists() || issue.Get("retryable").Bool() != (status == http.StatusServiceUnavailable) {
			t.Fatalf("unexpected preview error contract: %s", w.Body)
		}
		return result
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if gjson.GetBytes(w.Body.Bytes(), "outbound_tier").Exists() != (result.OutboundStatus == "set") {
		t.Fatalf("unexpected outbound_tier presence: %s", w.Body)
	}
	selected := false
	for _, layer := range result.Layers {
		want := !selected && layer.Policy != "inherit"
		if layer.Selected != want || (want && (layer.Source != result.Source || layer.Policy != result.Policy)) {
			t.Fatalf("inconsistent layer selection: %s", w.Body)
		}
		selected = selected || want
	}
	if !selected && (result.Source != "inherit" || result.Policy != "inherit") {
		t.Fatalf("unexpected inherited policy: %s", w.Body)
	}
	return result
}

func TestServiceTierPreviewFile(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir()}
	cfg.Routing.ServiceTierPolicy = "force-fast"
	cfg.Routing.PriorityOverrides = []config.RoutingPriorityOverride{{Priority: -3, ServiceTierPolicy: "force-standard"}}
	cfg.Codex.ServiceTierRules = []config.CodexServiceTierRule{
		{Models: []string{"*"}, Tiers: []string{"flex"}},
		{Models: []string{"public"}, Tiers: []string{"fast"}},
	}
	store := &countingAuthStore{}
	manager := coreauth.NewManager(store, nil, nil)
	a := &coreauth.Auth{ID: "sample.json", FileName: "sample.json", Provider: "codex",
		Attributes: map[string]string{"priority": "-3", "header:Authorization": "private-fixture"},
		Metadata: map[string]any{"access_token": "private-fixture-token", coreauth.TierPolicyField: "allow-client",
			coreauth.TierModelsField: map[string]any{"upstream": "default-fast", "public": "force-standard", "private-fixture-model": "force-fast"}}}
	if _, err := manager.Register(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	plain := &coreauth.Auth{ID: "plain.json", FileName: "plain.json", Provider: "codex",
		Attributes: map[string]string{"priority": "-3"}, Metadata: map[string]any{"type": "codex", "refresh_token": "private-fixture"}}
	if _, err := manager.Register(t.Context(), plain); err != nil {
		t.Fatal(err)
	}
	saves := store.saveCalls
	resolver := &codexPlanRefreshProxyResolver{}
	manager.SetProxyResolver(resolver)
	h := &Handler{settings: configurationStore{draft: cfg}, authManager: manager}
	before, _ := manager.GetByID(a.ID)
	const base = `{"name":"sample.json","model":"upstream(high)"`
	wantLayers := []coreauth.ServiceTierLayer{
		{Source: "model", Policy: "default-fast", Selected: true},
		{Source: "credential", Policy: "allow-client"},
		{Source: "priority", Policy: "force-standard"},
		{Source: "global", Policy: "force-fast"},
	}
	for _, tc := range []struct{ extra, status, tier, reason string }{
		{``, "set", "priority", "default-fast"},
		{`,"requested_model":"public(high)","service_tier":"FAST"`, "set", "priority", "client"},
		{`,"requested_model":"public","service_tier":"flex"`, "omit", "", "client-filtered"},
		{`,"requested_model":"other","service_tier":"flex"`, "set", "flex", "client"},
		{`,"service_tier":"default"`, "set", "default", "client"},
		{`,"service_tier":"fast"`, "unknown", "", "requested-model-required"},
		{`,"requested_model":"auto","service_tier":"fast"`, "unknown", "", "requested-model-required"},
		{`,"requested_model":"auto(high)","service_tier":"flex"`, "unknown", "", "requested-model-required"},
		{`,"requested_model":"auto","service_tier":"default"`, "set", "default", "client"},
		{`,"requested_model":"auto","service_tier":null`, "omit", "", "client-filtered"},
		{`,"requested_model":"auto"`, "set", "priority", "default-fast"},
		{`,"service_tier":"auto"`, "omit", "", "client-filtered"},
		{`,"service_tier":null`, "omit", "", "client-filtered"},
		{`,"service_tier":"private-fixture"`, "omit", "", "client-filtered"},
		{`,"service_tier":"priority","service\u005ftier":"flex"`, "omit", "", "client-filtered"},
	} {
		got := requestTierPreview(t, h, base+tc.extra+"}", 200)
		if got.Priority != -3 || !reflect.DeepEqual(got.Layers, wantLayers) || got.OutboundStatus != tc.status ||
			got.OutboundTier != tc.tier || got.Reason != tc.reason || (tc.status == "unknown" && !strings.Contains(got.Message, "requested_model")) {
			t.Errorf("%s: %+v", tc.extra, got)
		}
	}
	got := requestTierPreview(t, h, `{"name":"sample.json","model":"other"}`, 200)
	if got.Source != "credential" || got.Reason != "client-omitted" || got.OutboundStatus != "omit" {
		t.Fatal(got)
	}
	got = requestTierPreview(t, h, `{"name":"plain.json","model":"upstream","service_tier":"fast"}`, 200)
	if got.Source != "priority" || got.Priority != -3 || got.OutboundTier != "default" || got.Reason != "forced" {
		t.Fatal(got)
	}
	if store.saveCalls != saves || resolver.calls.Load() != 0 {
		t.Fatal("preview persisted a credential or resolved a proxy")
	}
	after, _ := manager.GetByID(a.ID)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("file credential changed")
	}
	if entries, err := os.ReadDir(cfg.AuthDir); err != nil || len(entries) != 0 {
		t.Fatal("preview wrote to the credential directory", err)
	}
}

func TestServiceTierPreviewChannels(t *testing.T) {
	cfg := &config.Config{}
	cfg.Routing.ServiceTierPolicy = "force-standard"
	cfg.Routing.PriorityOverrides = []config.RoutingPriorityOverride{{Priority: 0, ServiceTierPolicy: "force-fast"}}
	cfg.Codex.ServiceTierRules = []config.CodexServiceTierRule{{Models: []string{"*"}}}
	cfg.CodexKey = []config.CodexKey{
		{APIManagement: config.APIManagement{CredentialID: "single"}, Priority: 5, APIKey: "private-fixture-key",
			ServiceTierSettings: config.ServiceTierSettings{ServiceTierModels: map[string]string{"m": "allow-client"}}},
	}
	zero := 0
	cfg.OpenAICompatibility = []config.OpenAICompatibility{{
		APIManagement: config.APIManagement{CredentialID: "parent"}, Name: "private-fixture-channel", Priority: -8,
		ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "force-fast", ServiceTierModels: map[string]string{"m": "allow-client"}},
		APIKeyEntries: []config.OpenAICompatibilityAPIKey{
			{APIManagement: config.APIManagement{CredentialID: "first"}, Priority: &zero, APIKey: "private-fixture-key",
				ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "force-standard", ServiceTierModels: map[string]string{"m": "default-fast"}}},
			{APIManagement: config.APIManagement{CredentialID: "second"}, ProxyURL: "http://private-fixture.invalid"},
		},
	}, {
		APIManagement: config.APIManagement{CredentialID: "standalone"},
	}}
	h := &Handler{settings: configurationStore{draft: cfg}}
	snapshot := h.currentConfig()
	before, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id, model, source, policy, tier string
		priority                        int
	}{
		{"first", "m", "model", "default-fast", "flex", 0},
		{"first", "other", "credential", "force-standard", "default", 0},
		{"second", "m", "channel-model", "allow-client", "flex", -8},
		{"second", "other", "channel", "force-fast", "priority", -8},
		{"standalone", "m", "priority", "force-fast", "priority", 0},
		{"single", "other", "global", "force-standard", "default", 5},
		{"single", "m", "model", "allow-client", "", 5},
	} {
		got := requestTierPreview(t, h, `{"config_id":"`+tc.id+`","model":"`+tc.model+`","service_tier":"flex"}`, 200)
		if got.Source != tc.source || got.Policy != tc.policy || got.Priority != tc.priority || got.OutboundTier != tc.tier {
			t.Errorf("%+v: %+v", tc, got)
		}
		want := []string{"model", "credential", "priority", "global"}
		if tc.id == "first" || tc.id == "second" {
			want = []string{"model", "credential", "channel-model", "channel", "priority", "global"}
		}
		var sources []string
		for _, layer := range got.Layers {
			sources = append(sources, layer.Source)
		}
		if !reflect.DeepEqual(sources, want) {
			t.Fatalf("unexpected scopes: %+v", got)
		}
	}
	requestTierPreview(t, h, `{"config_id":"parent","model":"m"}`, 400)
	after, err := json.Marshal(snapshot)
	if err != nil || string(before) != string(after) || h.currentConfig() != snapshot {
		t.Fatal("preview changed the configuration snapshot", err)
	}
}

func TestServiceTierPreviewLegacyAndCapabilities(t *testing.T) {
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIManagement: config.APIManagement{CredentialID: "key"}}}}
	cfg.Routing.ServiceTierPolicy = "inherit"
	cfg.Codex.AllowClientServiceTier = true
	cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"service_tier": "flex"}}}
	h := &Handler{settings: configurationStore{draft: cfg}}
	got := requestTierPreview(t, h, `{"config_id":"key","model":"m","service_tier":"priority"}`, 200)
	if got.OutboundStatus != "unknown" || got.Reason != "legacy-payload" || !strings.Contains(got.Message, "Payload") ||
		got.Source != "inherit" || got.Policy != "inherit" || len(got.Layers) != 4 {
		t.Fatal(got)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/config", nil)
	h.GetConfig(c)
	for _, feature := range []string{"service-tier-policy-supported", "service-tier-preview-supported"} {
		if !gjson.GetBytes(w.Body.Bytes(), feature).Bool() {
			t.Errorf("missing capability %s", feature)
		}
	}
}

func TestServiceTierPreviewErrors(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir(), ClaudeKey: []config.ClaudeKey{{APIManagement: config.APIManagement{CredentialID: "unsupported"}}}}
	manager := coreauth.NewManager(nil, nil, nil)
	for _, a := range []*coreauth.Auth{
		{ID: "other.json", FileName: "other.json", Provider: "claude"},
		{ID: "runtime.json", Provider: "codex", Attributes: map[string]string{"runtime_only": "true"}},
		{ID: "configured.json", Provider: "codex", Attributes: map[string]string{"config_id": "private-fixture"}},
	} {
		if _, err := manager.Register(t.Context(), a); err != nil {
			t.Fatal(err)
		}
	}
	h := &Handler{settings: configurationStore{draft: cfg}, authManager: manager}
	for _, body := range []string{
		`null`, `[]`, `{`, `{} {}`, `{"model":"m"}`, `{"name":"sample.json","config_id":"key","model":"m"}`,
		`{"name":"sample.json"}`, `{"name":"sample.json","model":"*"}`, `{"name":"sample.json","model":"(high)"}`,
		`{"name":"../private-fixture.json","model":"m"}`, `{"name":"other.json","model":"m"}`,
		`{"config_id":"unsupported","model":"m"}`, `{"config_id":"bad/id","model":"m"}`,
		`{"config_id":"id","model":"m","requested_model":"wild*"}`, `{"config_id":"id","model":["m"]}`,
		`{"config_id":"id","model":"m","api_key":"private-fixture"}`, `{"name":"x.json","model":"a","model":"b"}`,
		`{"config_id":"id","model":"` + strings.Repeat("m", 257) + `"}`, `{"config_id":"id","model":"m"}` + strings.Repeat(" ", 8192),
	} {
		requestTierPreview(t, h, body, 400)
	}
	for _, body := range []string{`{"name":"private-fixture.json","model":"m"}`, `{"config_id":"private-fixture","model":"m"}`,
		`{"name":"runtime.json","model":"m"}`, `{"name":"configured.json","model":"m"}`} {
		requestTierPreview(t, h, body, 404)
	}
	requestTierPreview(t, &Handler{settings: configurationStore{draft: cfg}}, `{"name":"sample.json","model":"m"}`, 503)
	requestTierPreview(t, &Handler{}, `{"config_id":"id","model":"m"}`, 503)
}

func TestServiceTierPreviewExactConfigID(t *testing.T) {
	cfg := &config.Config{CodexKey: []config.CodexKey{
		{APIManagement: config.APIManagement{CredentialID: "key"}, Priority: 1,
			ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "force-standard"}},
		{APIManagement: config.APIManagement{CredentialID: " key "}, Priority: 2,
			ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "force-fast"}},
	}}
	if err := cfg.ValidateAPICredentials(); err != nil {
		t.Fatal(err)
	}
	h := &Handler{}
	if err := h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	// SetConfig publishes an indexed clone. The manager independently
	// compiles the original config into the routing snapshot used at execution.
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(cfg)
	ctx := manager.WithRoutingPolicySnapshot(t.Context())
	for _, tc := range []struct {
		id       string
		priority int
		tier     string
	}{
		{"key", 1, "default"},
		{" key ", 2, "priority"},
	} {
		got := requestTierPreview(t, h, fmt.Sprintf(`{"config_id":%q,"model":"m"}`, tc.id), 200)
		a := &coreauth.Auth{Attributes: map[string]string{"config_id": tc.id}}
		body := helps.ApplyServiceTierPolicy(ctx, cfg, a, "m", nil, nil, []byte("{}"), nil, nil)
		if got.Priority != tc.priority || got.Source != "credential" || got.OutboundTier != tc.tier ||
			got.OutboundTier != gjson.GetBytes(body, "service_tier").String() {
			t.Fatalf("config_id=%q: preview=%+v, outbound=%s", tc.id, got, body)
		}
	}
	requestTierPreview(t, h, `{"config_id":" key","model":"m"}`, 404)
	requestTierPreview(t, h, `{"config_id":"   ","model":"m"}`, 400)
	requestTierPreview(t, h, `{"config_id":"`+strings.Repeat(" ", 254)+`key","model":"m"}`, 400)
}

func TestServiceTierPreviewBaseModelLength(t *testing.T) {
	model := strings.Repeat("m", 256)
	public := strings.Repeat("é", 128)
	cfg := &config.Config{CodexKey: []config.CodexKey{{
		APIManagement:       config.APIManagement{CredentialID: "key"},
		ServiceTierSettings: config.ServiceTierSettings{ServiceTierModels: map[string]string{model: "allow-client"}},
	}}}
	cfg.Codex.ServiceTierRules = []config.CodexServiceTierRule{
		{Models: []string{"*"}},
		{Models: []string{public}, Tiers: []string{"fast"}},
	}
	if err := cfg.ValidateCodexServiceTiers(); err != nil {
		t.Fatal(err)
	}
	h := &Handler{settings: configurationStore{draft: cfg}}
	const body = `{"config_id":"key","model":%q,"requested_model":%q,"service_tier":"fast"}`
	got := requestTierPreview(t, h, fmt.Sprintf(body, model+"(high)", public+"(low)"), 200)
	if got.Source != "model" || got.OutboundTier != "priority" || got.Reason != "client" {
		t.Fatalf("suffixed base IDs: %+v", got)
	}
	requestTierPreview(t, h, fmt.Sprintf(body, model+"x(high)", public), 400)
	requestTierPreview(t, h, fmt.Sprintf(body, model, public+"x(high)"), 400)
}

func TestServiceTierPreviewUnresolvedModelAgreement(t *testing.T) {
	allow := config.CodexServiceTierRule{Models: []string{"a", "b"}, Tiers: []string{" FAST "}}
	deny := config.CodexServiceTierRule{Models: []string{"other"}, Tiers: []string{"flex"}}
	for _, tc := range []struct {
		name                 string
		rules                []config.CodexServiceTierRule
		status, reason, tier string
	}{
		{"unrestricted", nil, "set", "client", "priority"},
		{"all allow including unmatched", []config.CodexServiceTierRule{allow}, "set", "client", "priority"},
		{"unmatched allows", []config.CodexServiceTierRule{deny}, "unknown", "requested-model-required", ""},
		{"all deny", []config.CodexServiceTierRule{deny, {Models: []string{"*"}}}, "omit", "client-filtered", ""},
		{"exact denies", []config.CodexServiceTierRule{deny, {Models: []string{"*", "alias"}, Tiers: []string{"Priority"}}}, "unknown", "requested-model-required", ""},
		{"all allow", []config.CodexServiceTierRule{allow, {Models: []string{" * "}, Tiers: []string{"priority"}}}, "set", "client", "priority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{CodexKey: []config.CodexKey{{APIManagement: config.APIManagement{CredentialID: "key"}}}}
			cfg.Routing.ServiceTierPolicy = "default-fast"
			cfg.Codex.ServiceTierRules = tc.rules
			if err := cfg.ValidateCodexServiceTiers(); err != nil {
				t.Fatal(err)
			}
			h := &Handler{settings: configurationStore{draft: cfg}}
			for _, requested := range []string{"", "auto", "auto(high)"} {
				got := requestTierPreview(t, h, fmt.Sprintf(`{"config_id":"key","model":"a","requested_model":%q,"service_tier":"FAST"}`, requested), 200)
				if got.OutboundStatus != tc.status || got.Reason != tc.reason || got.OutboundTier != tc.tier {
					t.Errorf("requested_model=%q: %+v", requested, got)
				}
			}
		})
	}
}

func TestServiceTierPreviewConcurrentPublication(t *testing.T) {
	build := func(priority int, tiers ...string) *config.Config {
		cfg := &config.Config{CodexKey: []config.CodexKey{{
			APIManagement: config.APIManagement{CredentialID: "key"}, Priority: priority,
			ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "allow-client"},
		}}}
		cfg.Codex.ServiceTierRules = []config.CodexServiceTierRule{
			{Models: []string{"*"}, Tiers: tiers},
			{Models: []string{"alias"}, Tiers: tiers},
		}
		return cfg
	}
	configs := []*config.Config{build(1, "FAST"), build(2, "flex")}
	h := &Handler{}
	if err := h.SetConfig(configs[0]); err != nil {
		t.Fatal(err)
	}
	var writers sync.WaitGroup
	writers.Go(func() {
		for i := range 8 {
			if err := h.SetConfig(configs[(i+1)%2]); err != nil {
				t.Error(err)
				return
			}
		}
	})
	defer writers.Wait()
	for range 64 {
		got := requestTierPreview(t, h, `{"config_id":"key","model":"m","requested_model":"auto","service_tier":"fast"}`, 200)
		if (got.Priority == 1 && got.OutboundTier == "priority" && got.Reason == "client") ||
			(got.Priority == 2 && got.OutboundStatus == "omit" && got.Reason == "client-filtered") {
			continue
		}
		t.Fatalf("inconsistent published preview: %+v", got)
	}
}

func BenchmarkServiceTierPreviewUnresolved(b *testing.B) {
	rules := make([]config.CodexServiceTierRule, 64)
	for i := range rules {
		rules[i].Tiers = []string{"priority", "flex"}
		for j := range 64 {
			rules[i].Models = append(rules[i].Models, fmt.Sprintf("m%d-%d", i, j))
		}
	}
	raw := []byte(`{"config_id":"id","model":"gpt-5","service_tier":"fast"}`)
	b.ReportAllocs()
	for b.Loop() {
		var result serviceTierPreviewResponse
		result.Policy = config.TierAllowClient
		result.selectOutbound(raw, "", rules)
		if result.OutboundTier != "priority" {
			b.Fatal(result)
		}
	}
}

func TestServiceTierPreviewUnavailableInSolverMode(t *testing.T) {
	h := &Handler{settings: configurationStore{draft: &config.Config{}}, sentinelOnly: true}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/config", nil)
	h.GetConfig(c)
	if w.Code != 200 || gjson.GetBytes(w.Body.Bytes(), "service-tier-preview-supported").Bool() {
		t.Fatal("solver role must not advertise the proxy preview endpoint")
	}
}
