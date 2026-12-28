package management

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"gopkg.in/yaml.v3"
)

func TestProxyPoolManagementReturnsSecretsAndMigratesRuleOnRename(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.POST("/proxy-pools", h.PostProxyPool)
	router.GET("/proxy-pools", h.GetProxyPools)
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)
	router.PUT("/proxy-rules", h.PutProxyRules)
	router.GET("/proxy-rules", h.GetProxyRules)

	create := performProxyConfigRequest(router, http.MethodPost, "/proxy-pools", `{
		"name":"residential",
		"entries":[
			{"id":"geo","url-template":"http://user:secret@proxy.example","ports":"3334,3336-3338"},
			{"id":"backup","url-template":"http://backup.example:8080"}
		]
	}`)
	if create.Code != http.StatusOK {
		t.Fatalf("create status = %d; body=%s", create.Code, create.Body.String())
	}

	get := performProxyConfigRequest(router, http.MethodGet, "/proxy-pools", "")
	if !strings.Contains(get.Body.String(), "http://user:secret@proxy.example") || strings.Contains(get.Body.String(), "********") {
		t.Fatalf("GET response did not return the complete credential: %s", get.Body.String())
	}
	if got := get.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if cfg.ProxyPools[0].Entries[0].URLTemplate != "http://user:secret@proxy.example" {
		t.Fatalf("stored URL was mutated: %q", cfg.ProxyPools[0].Entries[0].URLTemplate)
	}
	updateEntry := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{
		"entries":[{"id":"geo","url-template":"http://user:********@proxy.example","ports":"9000-9002"}]
	}`)
	if updateEntry.Code != http.StatusOK {
		t.Fatalf("entry patch status = %d; body=%s", updateEntry.Code, updateEntry.Body.String())
	}
	if got := cfg.ProxyPools[0].Entries[0]; got.URLTemplate != "http://user:secret@proxy.example" || got.Ports != "9000-9002" {
		t.Fatalf("entry patch = %#v", got)
	}
	if len(cfg.ProxyPools[0].Entries) != 2 || cfg.ProxyPools[0].Entries[1].ID != "backup" {
		t.Fatalf("partial entry patch removed an entry: %#v", cfg.ProxyPools[0].Entries)
	}
	deleteEntry := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"delete-entry-ids":["backup"]}`)
	if deleteEntry.Code != http.StatusOK {
		t.Fatalf("entry delete status = %d; body=%s", deleteEntry.Code, deleteEntry.Body.String())
	}
	if len(cfg.ProxyPools[0].Entries) != 1 || cfg.ProxyPools[0].Entries[0].ID != "geo" {
		t.Fatalf("entry delete result = %#v", cfg.ProxyPools[0].Entries)
	}

	rules := performProxyConfigRequest(router, http.MethodPut, "/proxy-rules", `[{"name":"web","targets":[{"pool":"residential","priority":10},{"direct":true}],"providers":["chatgpt-web"]}]`)
	if rules.Code != http.StatusOK {
		t.Fatalf("put rules status = %d; body=%s", rules.Code, rules.Body.String())
	}
	if !strings.Contains(rules.Body.String(), `"schema_version":2`) || !strings.Contains(rules.Body.String(), `"proxy-rules"`) {
		t.Fatalf("put rules v2 response = %s", rules.Body.String())
	}
	rename := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"name":"primary"}`)
	if rename.Code != http.StatusOK {
		t.Fatalf("rename status = %d; body=%s", rename.Code, rename.Body.String())
	}
	if got := cfg.ProxyRules[0].Targets; len(got) != 2 || got[0].Pool != "primary" || !got[1].Direct {
		t.Fatalf("rule targets after rename = %#v, want primary", got)
	}
	getRules := performProxyConfigRequest(router, http.MethodGet, "/proxy-rules", "")
	if getRules.Code != http.StatusOK || !strings.Contains(getRules.Body.String(), `"schema_version":2`) || !strings.Contains(getRules.Body.String(), `"targets"`) {
		t.Fatalf("v2 rules response = %d %s", getRules.Code, getRules.Body.String())
	}
}

func TestProxyPoolManagementPatchesSpreadBindings(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.POST("/proxy-pools", h.PostProxyPool)
	router.GET("/proxy-pools", h.GetProxyPools)
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)

	create := performProxyConfigRequest(router, http.MethodPost, "/proxy-pools", `{
		"name":"residential",
		"spread-bindings":true,
		"entries":[{"id":"node","url-template":"http://proxy.example:8080"}]
	}`)
	if create.Code != http.StatusOK || len(cfg.ProxyPools) != 1 || !cfg.ProxyPools[0].SpreadBindings {
		t.Fatalf("create spread pool status/config = %d/%#v; body=%s", create.Code, cfg.ProxyPools, create.Body.String())
	}

	patch := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"spread-bindings":false}`)
	if patch.Code != http.StatusOK || cfg.ProxyPools[0].SpreadBindings {
		t.Fatalf("patch spread pool status/config = %d/%#v; body=%s", patch.Code, cfg.ProxyPools[0], patch.Body.String())
	}
	get := performProxyConfigRequest(router, http.MethodGet, "/proxy-pools", "")
	if get.Code != http.StatusOK || strings.Contains(get.Body.String(), `"spread-bindings":true`) {
		t.Fatalf("get spread pool response = %d %s", get.Code, get.Body.String())
	}
}

func TestPutProxyRulesRejectsUnsupportedSchemaVersion(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	h := NewHandler(&config.Config{}, configPath, nil)
	router := gin.New()
	router.PUT("/proxy-rules", h.PutProxyRules)
	response := performProxyConfigRequest(router, http.MethodPut, "/proxy-rules", `{"schema_version":3,"value":[]}`)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", response.Code, response.Body.String())
	}
}

func TestProxyPoolManagementSynchronizesRuntimeAfterPersistence(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{}
	proxyRuntime, errRuntime := proxypool.NewManager(configPath, cfg)
	if errRuntime != nil {
		t.Fatalf("NewManager() error = %v", errRuntime)
	}
	h := NewHandler(cfg, configPath, nil)
	h.SetProxyPoolManager(proxyRuntime)
	router := gin.New()
	router.POST("/proxy-pools", h.PostProxyPool)
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)

	created := performProxyConfigRequest(router, http.MethodPost, "/proxy-pools", `{
		"name":"residential",
		"entries":[{"id":"node","url-template":"http://proxy.example:8080"}]
	}`)
	if created.Code != http.StatusOK {
		t.Fatalf("create status = %d; body=%s", created.Code, created.Body.String())
	}
	statuses := proxyRuntime.PoolStatuses()
	if len(statuses) != 1 || statuses[0].Name != "residential" {
		t.Fatalf("runtime statuses after create = %#v", statuses)
	}

	renamed := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"name":"primary"}`)
	if renamed.Code != http.StatusOK {
		t.Fatalf("rename status = %d; body=%s", renamed.Code, renamed.Body.String())
	}
	statuses = proxyRuntime.PoolStatuses()
	if len(statuses) != 1 || statuses[0].Name != "primary" {
		t.Fatalf("runtime statuses after rename = %#v", statuses)
	}
}

func TestPersistLockedRollsBackDiskMemoryAndRuntimeOnProxyUpdateFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	const previousBody = "proxy-pools: []\nproxy-rules: []\n"
	if errWrite := os.WriteFile(configPath, []byte(previousBody), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{}
	proxyRuntime, errRuntime := proxypool.NewManager(configPath, cfg)
	if errRuntime != nil {
		t.Fatalf("NewManager() error = %v", errRuntime)
	}
	h := NewHandler(cfg, configPath, nil)
	h.SetProxyPoolManager(proxyRuntime)
	invalidPools := []config.ProxyPoolConfig{{
		Name: "invalid",
		Entries: []config.ProxyPoolEntryConfig{{
			ID:          "node",
			URLTemplate: "http://proxy.example:8080",
			Ports:       "0",
		}},
	}}

	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPatch, "/proxy-pools", nil)
	saved := h.changeSetting(ctx, func(candidate *config.Config) bool {
		candidate.ProxyPools = invalidPools
		return true
	})
	if saved {
		t.Fatal("persist() succeeded for invalid proxy runtime configuration")
	}
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", recorder.Code, recorder.Body.String())
	}
	if len(cfg.ProxyPools) != 0 || len(cfg.ProxyRules) != 0 {
		t.Fatalf("in-memory configuration was not rolled back: %#v %#v", cfg.ProxyPools, cfg.ProxyRules)
	}
	persisted, errRead := os.ReadFile(configPath)
	if errRead != nil {
		t.Fatalf("read config: %v", errRead)
	}
	if string(persisted) != previousBody {
		t.Fatalf("persisted config = %q, want %q", persisted, previousBody)
	}
	if statuses := proxyRuntime.PoolStatuses(); len(statuses) != 0 {
		t.Fatalf("runtime configuration changed after rejected update: %#v", statuses)
	}
}

func TestSetConfigKeepsPreviousHandlerConfigWhenProxyRuntimeRejectsUpdate(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	previous := &config.Config{}
	proxyRuntime, errRuntime := proxypool.NewManager(configPath, previous)
	if errRuntime != nil {
		t.Fatalf("NewManager() error = %v", errRuntime)
	}
	h := NewHandler(previous, configPath, nil)
	h.SetProxyPoolManager(proxyRuntime)
	invalid := &config.Config{SDKConfig: config.SDKConfig{ProxyPools: []config.ProxyPoolConfig{{
		Name: "invalid",
		Entries: []config.ProxyPoolEntryConfig{{
			ID:          "node",
			URLTemplate: "http://proxy.example:8080",
			Ports:       "70000",
		}},
	}}}}

	h.SetConfig(invalid)

	h.settings.mu.Lock()
	got := h.settings.draft
	h.settings.mu.Unlock()
	if got != previous {
		t.Fatal("handler replaced its config after proxy runtime rejected update")
	}
	if statuses := proxyRuntime.PoolStatuses(); len(statuses) != 0 {
		t.Fatalf("runtime configuration changed after rejected SetConfig: %#v", statuses)
	}
}

func TestPutConfigYAMLSynchronizesProxyPoolRuntimeBeforeResponse(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{}
	proxyRuntime, errRuntime := proxypool.NewManager(configPath, cfg)
	if errRuntime != nil {
		t.Fatalf("NewManager() error = %v", errRuntime)
	}
	h := NewHandler(cfg, configPath, nil)
	h.SetProxyPoolManager(proxyRuntime)
	body := `proxy-pools:
  - name: uploaded
    entries:
      - id: node
        url-template: http://proxy.example:8080
proxy-rules:
  - name: codex
    pool: uploaded
    providers: [codex]
`
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPut, "/config.yaml", strings.NewReader(body))

	h.PutConfigYAML(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("PutConfigYAML() status = %d; body=%s", recorder.Code, recorder.Body.String())
	}
	statuses := proxyRuntime.PoolStatuses()
	if len(statuses) != 1 || statuses[0].Name != "uploaded" {
		t.Fatalf("runtime statuses after upload = %+v", statuses)
	}
}

func TestProxyPoolRenameMigratesPersistedRuntimeBinding(t *testing.T) {
	gin.SetMode(gin.TestMode)
	directory := t.TempDir()
	configPath := filepath.Join(directory, "config.yaml")
	rawConfig := `proxy-pools:
  - name: residential
    entries:
      - id: node
        url-template: http://proxy.example:8080
proxy-rules:
  - name: codex
    pool: residential
    providers: [codex]
`
	if errWrite := os.WriteFile(configPath, []byte(rawConfig), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	stateDirectory := filepath.Join(directory, ".cli-proxy-api")
	if errMkdir := os.MkdirAll(stateDirectory, 0o700); errMkdir != nil {
		t.Fatalf("create state directory: %v", errMkdir)
	}
	state := `{"version":1,"bindings":{"auth-a":{"id":"binding-a","auth_id":"auth-a","pool":"residential","entry":"node","bound_at":"2026-07-16T00:00:00Z"}}}`
	if errWrite := os.WriteFile(filepath.Join(stateDirectory, "proxy-bindings.json"), []byte(state), 0o600); errWrite != nil {
		t.Fatalf("write binding state: %v", errWrite)
	}
	cfg, errLoad := config.LoadConfig(configPath)
	if errLoad != nil {
		t.Fatalf("LoadConfig() error = %v", errLoad)
	}
	proxyRuntime, errRuntime := proxypool.NewManager(configPath, cfg)
	if errRuntime != nil {
		t.Fatalf("NewManager() error = %v", errRuntime)
	}
	h := NewHandler(cfg, configPath, nil)
	h.SetProxyPoolManager(proxyRuntime)
	router := gin.New()
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)

	response := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"name":"primary"}`)
	if response.Code != http.StatusOK {
		t.Fatalf("rename status = %d; body=%s", response.Code, response.Body.String())
	}
	bindings := proxyRuntime.SortedBindings()
	if len(bindings) != 1 || bindings[0].ID != "binding-a" || bindings[0].Pool != "primary" {
		t.Fatalf("runtime bindings after rename = %+v", bindings)
	}
	restored, errRestore := proxypool.NewManager(configPath, cfg)
	if errRestore != nil {
		t.Fatalf("restore manager: %v", errRestore)
	}
	restoredBindings := restored.SortedBindings()
	if len(restoredBindings) != 1 || restoredBindings[0].ID != "binding-a" || restoredBindings[0].Pool != "primary" {
		t.Fatalf("restored bindings after rename = %+v", restoredBindings)
	}
}

func TestProxyPoolRenameFailureRestoresOriginalYAMLBytes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	directory := t.TempDir()
	configPath := filepath.Join(directory, "config.yaml")
	rawConfig := `# preserve this comment and formatting
proxy-pools:
  - name: residential
    entries:
      - id: node
        url-template: http://proxy.example:8080
proxy-rules:
  - name: codex
    pool: residential
    providers: [codex]
`
	if errWrite := os.WriteFile(configPath, []byte(rawConfig), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	stateDirectory := filepath.Join(directory, ".cli-proxy-api")
	if errMkdir := os.MkdirAll(stateDirectory, 0o700); errMkdir != nil {
		t.Fatalf("create state directory: %v", errMkdir)
	}
	statePath := filepath.Join(stateDirectory, "proxy-bindings.json")
	state := `{"version":1,"bindings":{"auth-a":{"id":"binding-a","auth_id":"auth-a","pool":"residential","entry":"node","bound_at":"2026-07-16T00:00:00Z"}}}`
	if errWrite := os.WriteFile(statePath, []byte(state), 0o600); errWrite != nil {
		t.Fatalf("write binding state: %v", errWrite)
	}
	cfg, errLoad := config.LoadConfig(configPath)
	if errLoad != nil {
		t.Fatalf("LoadConfig() error = %v", errLoad)
	}
	proxyRuntime, errRuntime := proxypool.NewManager(configPath, cfg)
	if errRuntime != nil {
		t.Fatalf("NewManager() error = %v", errRuntime)
	}
	if errRemove := os.Remove(statePath); errRemove != nil {
		t.Fatalf("remove binding state: %v", errRemove)
	}
	if errMkdir := os.Mkdir(statePath, 0o700); errMkdir != nil {
		t.Fatalf("replace binding state with directory: %v", errMkdir)
	}
	h := NewHandler(cfg, configPath, nil)
	h.SetProxyPoolManager(proxyRuntime)
	router := gin.New()
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)

	response := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"name":"primary"}`)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("rename status = %d, want 500; body=%s", response.Code, response.Body.String())
	}
	persisted, errRead := os.ReadFile(configPath)
	if errRead != nil {
		t.Fatalf("read config: %v", errRead)
	}
	if string(persisted) != rawConfig {
		t.Fatalf("rollback changed original YAML:\n%s\nwant:\n%s", persisted, rawConfig)
	}
	if cfg.ProxyPools[0].Name != "residential" || len(cfg.ProxyRules[0].Targets) != 1 || cfg.ProxyRules[0].Targets[0].Pool != "residential" {
		t.Fatalf("in-memory rename was not rolled back: %#v %#v", cfg.ProxyPools, cfg.ProxyRules)
	}
	statuses := proxyRuntime.PoolStatuses()
	if len(statuses) != 1 || statuses[0].Name != "residential" {
		t.Fatalf("runtime rename was not rolled back: %#v", statuses)
	}
}

func TestRestorePersistedConfigFileReportsFailure(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "config.yaml")
	if errMkdir := os.Mkdir(directory, 0o700); errMkdir != nil {
		t.Fatalf("create config path directory: %v", errMkdir)
	}
	h := &Handler{settings: configurationStore{path: directory}}
	previous := &config.Config{RequestRetry: 2}
	h.settings.published.Store(previous)
	h.settings.draft = &config.Config{}
	tx := configTransaction{store: &h.settings, apply: func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		return config.RuntimeApplyResult{}, nil
	}, publish: h.publishRuntimeSnapshot}
	result := tx.rollback(t.Context(), configPublication{
		before: previous, fallback: previous, source: []byte("proxy-pools: []\n"),
		published: &config.Config{SourceETag: "candidate"},
	}, errConfigCallback)
	if !errors.Is(result.err, errConfigCompensation) {
		t.Fatalf("expected failed compensation, got %v", result.err)
	}
	if h.settings.draft.RequestRetry != 2 || h.currentConfig() != previous {
		t.Fatal("failed file recovery did not restore the previous runtime view")
	}
}

func TestDeleteProxyPoolRejectsReferencedPool(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{SDKConfig: config.SDKConfig{
		ProxyPools: []config.ProxyPoolConfig{{Name: "pool", Entries: []config.ProxyPoolEntryConfig{{ID: "node", URLTemplate: "http://proxy.example:8080"}}}},
		ProxyRules: []config.ProxyRuleConfig{{Name: "rule", Targets: []config.ProxyRuleTargetConfig{{Pool: "pool"}, {Direct: true}}}},
	}}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.DELETE("/proxy-pools/:name", h.DeleteProxyPool)
	response := performProxyConfigRequest(router, http.MethodDelete, "/proxy-pools/pool", "")
	if response.Code != http.StatusConflict {
		t.Fatalf("delete status = %d, want 409; body=%s", response.Code, response.Body.String())
	}
	if len(cfg.ProxyPools) != 1 {
		t.Fatal("referenced pool was deleted")
	}
}

func TestGetConfigMasksGlobalAndPoolProxyPasswords(t *testing.T) {
	// Match a credential-specific marker, including in nested fields.
	// Legitimate capability names may contain the word "secret".
	const marker = "synthetic-proxy-password"
	proxy := func(user string) string { return "http://" + user + ":" + marker + "@proxy.example:8080" }
	rewriteBody := map[string]any{"trace": int64(9007199254740993)}
	cfg := &config.Config{SDKConfig: config.SDKConfig{
		ProxyURL: proxy("global"),
		ProxyPools: []config.ProxyPoolConfig{{Name: "pool", Entries: []config.ProxyPoolEntryConfig{{
			ID: "node", URLTemplate: "socks5h://pool:" + marker + "@proxy.example:1080",
		}}}},
		ErrorResponseRewrites: []config.ErrorResponseRewriteRule{{
			StatusCode: http.StatusTooManyRequests, ResponseBody: &rewriteBody,
		}},
	}, GeminiKey: []config.GeminiKey{{ProxyURL: proxy("gemini")}},
		InteractionsKey: []config.GeminiKey{{ProxyURL: proxy("interactions")}},
		CodexKey:        []config.CodexKey{{ProxyURL: proxy("codex")}},
		ClaudeKey:       []config.ClaudeKey{{ProxyURL: proxy("claude")}},
		VertexCompatAPIKey: []config.VertexCompatKey{{
			ProxyURL: proxy("vertex"),
		}},
		OpenAICompatibility: []config.OpenAICompatibility{{APIKeyEntries: []config.OpenAICompatibilityAPIKey{{
			ProxyURL: proxy("compat"),
		}}}},
	}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/config", nil)
	h.GetConfig(ctx)
	if strings.Contains(recorder.Body.String(), marker) {
		t.Fatal("config response leaked a proxy password")
	}
	if !strings.Contains(recorder.Body.String(), `"trace":9007199254740993`) {
		t.Fatalf("config response changed response-body integer: %s", recorder.Body.String())
	}
	var body map[string]any
	if errDecode := json.Unmarshal(recorder.Body.Bytes(), &body); errDecode != nil {
		t.Fatalf("decode config response: %v", errDecode)
	}
	if !strings.Contains(body["proxy-url"].(string), "********") {
		t.Fatalf("proxy-url was not masked: %#v", body["proxy-url"])
	}
	if cfg.GeminiKey[0].ProxyURL != proxy("gemini") ||
		cfg.OpenAICompatibility[0].APIKeyEntries[0].ProxyURL != proxy("compat") {
		t.Fatal("GetConfig mutated nested proxy URLs")
	}
}

func TestPutProxyURLPreservesMaskedPassword(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-url: http://user:secret@proxy.example:8080\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: "http://user:secret@proxy.example:8080"}}
	h := NewHandler(cfg, configPath, nil)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPut, "/proxy-url", strings.NewReader(`{"value":"http://user:********@proxy.example:8080"}`))
	ctx.Request.Header.Set("Content-Type", "application/json")
	h.Settings().PutProxyURL(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	if cfg.ProxyURL != "http://user:secret@proxy.example:8080" {
		t.Fatalf("ProxyURL changed to %q", cfg.ProxyURL)
	}

	replaceRecorder := httptest.NewRecorder()
	replaceContext, _ := gin.CreateTestContext(replaceRecorder)
	replaceContext.Request = httptest.NewRequest(http.MethodPut, "/proxy-url?replace-masked-proxy=true", strings.NewReader(`{"value":"http://user:********@proxy.example:8080"}`))
	replaceContext.Request.Header.Set("Content-Type", "application/json")
	h.Settings().PutProxyURL(replaceContext)
	if replaceRecorder.Code != http.StatusOK {
		t.Fatalf("explicit replacement status = %d; body=%s", replaceRecorder.Code, replaceRecorder.Body.String())
	}
	if cfg.ProxyURL != "http://user:********@proxy.example:8080" {
		t.Fatalf("explicit replacement ProxyURL = %q", cfg.ProxyURL)
	}
}

func TestPutProxyURLPreservesMaskedUsernameOnlyCredential(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	const rawProxyURL = "http://session-token@proxy.example:8080"
	if errWrite := os.WriteFile(configPath, []byte("proxy-url: "+rawProxyURL+"\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: rawProxyURL}}
	h := NewHandler(cfg, configPath, nil)

	getRecorder := httptest.NewRecorder()
	getContext, _ := gin.CreateTestContext(getRecorder)
	getContext.Request = httptest.NewRequest(http.MethodGet, "/proxy-url", nil)
	h.Settings().GetProxyURL(getContext)
	if getRecorder.Code != http.StatusOK {
		t.Fatalf("GET status = %d; body=%s", getRecorder.Code, getRecorder.Body.String())
	}
	var response struct {
		ProxyURL string `json:"proxy-url"`
	}
	if errDecode := json.Unmarshal(getRecorder.Body.Bytes(), &response); errDecode != nil {
		t.Fatalf("decode response: %v", errDecode)
	}

	putRecorder := httptest.NewRecorder()
	putContext, _ := gin.CreateTestContext(putRecorder)
	putContext.Request = httptest.NewRequest(http.MethodPut, "/proxy-url", strings.NewReader(`{"value":`+strconv.Quote(response.ProxyURL)+`}`))
	putContext.Request.Header.Set("Content-Type", "application/json")
	h.Settings().PutProxyURL(putContext)
	if putRecorder.Code != http.StatusOK {
		t.Fatalf("PUT status = %d; body=%s", putRecorder.Code, putRecorder.Body.String())
	}
	if cfg.ProxyURL != rawProxyURL {
		t.Fatalf("ProxyURL = %q, want original username-only credential", cfg.ProxyURL)
	}
	contents, errRead := os.ReadFile(configPath)
	if errRead != nil {
		t.Fatalf("read config: %v", errRead)
	}
	if !strings.Contains(string(contents), "session-token") || strings.Contains(string(contents), "********") {
		t.Fatalf("persisted config replaced username-only credential: %s", contents)
	}
}

func TestPutProxyURLPreservesMaskedMalformedCredential(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	const rawProxyURL = "http:/user:secret@proxy.example:8080"
	if errWrite := os.WriteFile(configPath, []byte("proxy-url: "+rawProxyURL+"\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: rawProxyURL}}
	h := NewHandler(cfg, configPath, nil)

	getRecorder := httptest.NewRecorder()
	getContext, _ := gin.CreateTestContext(getRecorder)
	getContext.Request = httptest.NewRequest(http.MethodGet, "/proxy-url", nil)
	h.Settings().GetProxyURL(getContext)
	var response struct {
		ProxyURL string `json:"proxy-url"`
	}
	if getRecorder.Code != http.StatusOK || json.Unmarshal(getRecorder.Body.Bytes(), &response) != nil {
		t.Fatalf("GET status/body = %d/%s", getRecorder.Code, getRecorder.Body.String())
	}

	putRecorder := httptest.NewRecorder()
	putContext, _ := gin.CreateTestContext(putRecorder)
	putContext.Request = httptest.NewRequest(http.MethodPut, "/proxy-url", strings.NewReader(`{"value":`+strconv.Quote(response.ProxyURL)+`}`))
	putContext.Request.Header.Set("Content-Type", "application/json")
	h.Settings().PutProxyURL(putContext)
	if putRecorder.Code != http.StatusOK || cfg.ProxyURL != rawProxyURL {
		t.Fatalf("PUT status/proxy = %d/%q, want original malformed credential", putRecorder.Code, cfg.ProxyURL)
	}
}

func TestProxyPoolGetReturnsCompleteCredentials(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	const rawProxyURL = "http://tenant-secret-{8}@proxy.example:8080"
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyPools: []config.ProxyPoolConfig{{
		Name: "residential",
		Entries: []config.ProxyPoolEntryConfig{{
			ID:          "node",
			URLTemplate: rawProxyURL,
		}},
	}}}}
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.GET("/proxy-pools", h.GetProxyPools)
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)

	get := performProxyConfigRequest(router, http.MethodGet, "/proxy-pools", "")
	var body struct {
		Pools []config.ProxyPoolConfig `json:"proxy-pools"`
	}
	if errDecode := json.Unmarshal(get.Body.Bytes(), &body); errDecode != nil {
		t.Fatalf("decode proxy pools: %v", errDecode)
	}
	if get.Code != http.StatusOK {
		t.Fatalf("GET status = %d; body=%s", get.Code, get.Body.String())
	}
	if got := get.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	returnedURL := body.Pools[0].Entries[0].URLTemplate
	if returnedURL != rawProxyURL {
		t.Fatalf("URLTemplate = %q, want complete credential", returnedURL)
	}
	patch := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"entries":[{"id":"node","url-template":`+strconv.Quote(returnedURL)+`}]} `)
	if patch.Code != http.StatusOK {
		t.Fatalf("PATCH status = %d; body=%s", patch.Code, patch.Body.String())
	}
	if got := cfg.ProxyPools[0].Entries[0].URLTemplate; got != rawProxyURL {
		t.Fatalf("URLTemplate = %q, want original username-only credential", got)
	}
}

func TestProxyPoolAllowsLiteralMaskedPassword(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.POST("/proxy-pools", h.PostProxyPool)
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)

	response := performProxyConfigRequest(router, http.MethodPost, "/proxy-pools", `{
		"name":"literal",
		"entries":[{"id":"node","url-template":"http://user:********@proxy.example:8080"}]
	}`)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", response.Code, response.Body.String())
	}
	response = performProxyConfigRequest(router, http.MethodPost, "/proxy-pools?replace-masked-proxy=true", `{
		"name":"literal",
		"entries":[{"id":"node","url-template":"http://user:********@proxy.example:8080"}]
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("explicit replacement status = %d; body=%s", response.Code, response.Body.String())
	}
	if got := cfg.ProxyPools[0].Entries[0].URLTemplate; got != "http://user:********@proxy.example:8080" {
		t.Fatalf("stored URL = %q", got)
	}
	reloaded, errReload := config.LoadConfig(configPath)
	if errReload != nil {
		t.Fatalf("reload config: %v", errReload)
	}
	if got := reloaded.ProxyPools[0].Entries[0].URLTemplate; got != "http://user:********@proxy.example:8080" {
		t.Fatalf("reloaded URL = %q", got)
	}
	patch := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/literal?replace-masked-proxy=true", `{
		"entries":[{"id":"node","url-template":"http://other:********@proxy.example:8080"}]
	}`)
	if patch.Code != http.StatusOK {
		t.Fatalf("explicit patch status = %d; body=%s", patch.Code, patch.Body.String())
	}
	if got := cfg.ProxyPools[0].Entries[0].URLTemplate; got != "http://other:********@proxy.example:8080" {
		t.Fatalf("patched URL = %q", got)
	}
	reloaded, errReload = config.LoadConfig(configPath)
	if errReload != nil {
		t.Fatalf("reload patched config: %v", errReload)
	}
	if got := reloaded.ProxyPools[0].Entries[0].URLTemplate; got != "http://other:********@proxy.example:8080" {
		t.Fatalf("reloaded patched URL = %q", got)
	}
}

func TestProxyPoolEmptyListsPersistAcrossReload(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	raw := `proxy-pools:
  - name: pool
    entries:
      - id: node
        url-template: http://proxy.example:8080
proxy-rules:
  - name: rule
    pool: pool
`
	if errWrite := os.WriteFile(configPath, []byte(raw), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg, errLoad := config.LoadConfig(configPath)
	if errLoad != nil {
		t.Fatalf("load config: %v", errLoad)
	}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.PUT("/proxy-rules", h.PutProxyRules)
	router.DELETE("/proxy-pools/:name", h.DeleteProxyPool)

	clearRules := performProxyConfigRequest(router, http.MethodPut, "/proxy-rules", `[]`)
	if clearRules.Code != http.StatusOK {
		t.Fatalf("clear rules status = %d; body=%s", clearRules.Code, clearRules.Body.String())
	}
	deletePool := performProxyConfigRequest(router, http.MethodDelete, "/proxy-pools/pool", "")
	if deletePool.Code != http.StatusOK {
		t.Fatalf("delete pool status = %d; body=%s", deletePool.Code, deletePool.Body.String())
	}
	reloaded, errReload := config.LoadConfig(configPath)
	if errReload != nil {
		t.Fatalf("reload config: %v", errReload)
	}
	if len(reloaded.ProxyPools) != 0 || len(reloaded.ProxyRules) != 0 {
		t.Fatalf("reloaded proxy config = pools:%#v rules:%#v", reloaded.ProxyPools, reloaded.ProxyRules)
	}
	persisted, errRead := os.ReadFile(configPath)
	if errRead != nil {
		t.Fatalf("read persisted config: %v", errRead)
	}
	var document map[string]any
	if errYAML := yaml.Unmarshal(persisted, &document); errYAML != nil {
		t.Fatalf("decode persisted config: %v", errYAML)
	}
	for _, key := range []string{"proxy-pools", "proxy-rules"} {
		value, exists := document[key]
		if !exists {
			t.Fatalf("persisted config omitted %s: %s", key, persisted)
		}
		items, isSequence := value.([]any)
		if !isSequence || len(items) != 0 {
			t.Fatalf("persisted %s = %#v, want explicit empty sequence", key, value)
		}
	}
	info, errStat := os.Stat(configPath)
	if errStat != nil {
		t.Fatalf("stat config: %v", errStat)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("config mode = %o, want 600", got)
	}
}

func TestProxyPoolCreateRollsBackOnPersistenceFailure(t *testing.T) {
	cfg := &config.Config{}
	configPath := filepath.Join(t.TempDir(), "missing", "config.yaml")
	proxyRuntime, errRuntime := proxypool.NewManager(configPath, cfg)
	if errRuntime != nil {
		t.Fatalf("NewManager() error = %v", errRuntime)
	}
	h := NewHandler(cfg, configPath, nil)
	h.SetProxyPoolManager(proxyRuntime)
	router := gin.New()
	router.POST("/proxy-pools", h.PostProxyPool)
	response := performProxyConfigRequest(router, http.MethodPost, "/proxy-pools", `{
		"name":"pool",
		"entries":[{"id":"node","url-template":"http://proxy.example:8080"}]
	}`)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
	}
	if len(cfg.ProxyPools) != 0 || len(cfg.ProxyRules) != 0 {
		t.Fatalf("configuration was not rolled back: %#v %#v", cfg.ProxyPools, cfg.ProxyRules)
	}
	if statuses := proxyRuntime.PoolStatuses(); len(statuses) != 0 {
		t.Fatalf("runtime configuration changed after persistence failure: %#v", statuses)
	}
}

func TestProxyPoolMutationsRollBackOnPersistenceFailure(t *testing.T) {
	missingConfigPath := func(t *testing.T) string {
		t.Helper()
		return filepath.Join(t.TempDir(), "missing", "config.yaml")
	}

	t.Run("patch rename", func(t *testing.T) {
		cfg := &config.Config{SDKConfig: config.SDKConfig{
			ProxyPools: []config.ProxyPoolConfig{{Name: "old", Entries: []config.ProxyPoolEntryConfig{{ID: "node", URLTemplate: "http://proxy.example:8080"}}}},
			ProxyRules: []config.ProxyRuleConfig{{Name: "rule", Pool: "old"}},
		}}
		h := NewHandler(cfg, missingConfigPath(t), nil)
		router := gin.New()
		router.PATCH("/proxy-pools/:name", h.PatchProxyPool)
		response := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/old", `{"name":"new"}`)
		if response.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
		}
		if cfg.ProxyPools[0].Name != "old" || cfg.ProxyRules[0].Pool != "old" {
			t.Fatalf("configuration was not rolled back: %#v %#v", cfg.ProxyPools, cfg.ProxyRules)
		}
	})

	t.Run("patch entries", func(t *testing.T) {
		cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyPools: []config.ProxyPoolConfig{{
			Name: "pool",
			Entries: []config.ProxyPoolEntryConfig{
				{ID: "first", URLTemplate: "http://first.example:8080"},
				{ID: "second", URLTemplate: "http://second.example:8080"},
			},
		}}}}
		h := NewHandler(cfg, missingConfigPath(t), nil)
		router := gin.New()
		router.PATCH("/proxy-pools/:name", h.PatchProxyPool)
		response := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/pool", `{
			"entries":[{"id":"first","ports":"9000"}],
			"delete-entry-ids":["second"]
		}`)
		if response.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
		}
		if len(cfg.ProxyPools[0].Entries) != 2 || cfg.ProxyPools[0].Entries[0].Ports != "" || cfg.ProxyPools[0].Entries[1].ID != "second" {
			t.Fatalf("nested entries were not rolled back: %#v", cfg.ProxyPools[0].Entries)
		}
	})

	t.Run("delete", func(t *testing.T) {
		cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyPools: []config.ProxyPoolConfig{{
			Name: "pool", Entries: []config.ProxyPoolEntryConfig{{ID: "node", URLTemplate: "http://proxy.example:8080"}},
		}}}}
		h := NewHandler(cfg, missingConfigPath(t), nil)
		router := gin.New()
		router.DELETE("/proxy-pools/:name", h.DeleteProxyPool)
		response := performProxyConfigRequest(router, http.MethodDelete, "/proxy-pools/pool", "")
		if response.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
		}
		if len(cfg.ProxyPools) != 1 || cfg.ProxyPools[0].Name != "pool" {
			t.Fatalf("configuration was not rolled back: %#v", cfg.ProxyPools)
		}
	})

	t.Run("put rules", func(t *testing.T) {
		cfg := &config.Config{SDKConfig: config.SDKConfig{
			ProxyPools: []config.ProxyPoolConfig{{Name: "pool", Entries: []config.ProxyPoolEntryConfig{{ID: "node", URLTemplate: "http://proxy.example:8080"}}}},
			ProxyRules: []config.ProxyRuleConfig{{Name: "old", Pool: "pool", Providers: []string{"codex"}}},
		}}
		h := NewHandler(cfg, missingConfigPath(t), nil)
		router := gin.New()
		router.PUT("/proxy-rules", h.PutProxyRules)
		response := performProxyConfigRequest(router, http.MethodPut, "/proxy-rules", `[{"name":"new","pool":"pool","providers":["xai"]}]`)
		if response.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
		}
		if len(cfg.ProxyRules) != 1 || cfg.ProxyRules[0].Name != "old" || cfg.ProxyRules[0].Providers[0] != "codex" {
			t.Fatalf("configuration was not rolled back: %#v", cfg.ProxyRules)
		}
	})
}

func TestProxyPoolValidationErrorDoesNotLeakPassword(t *testing.T) {
	cfg := &config.Config{}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	router := gin.New()
	router.POST("/proxy-pools", h.PostProxyPool)
	response := performProxyConfigRequest(router, http.MethodPost, "/proxy-pools", `{
		"name":"pool",
		"entries":[{"id":"node","url-template":"http://user:sec%ret@proxy.example:8080"}]
	}`)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), "sec%ret") {
		t.Fatalf("validation response leaked password: %s", response.Body.String())
	}
}

func TestProviderPatchRejectsAmbiguousMatch(t *testing.T) {
	cfg := &config.Config{ClaudeKey: []config.ClaudeKey{{APIKey: "key"}, {APIKey: "key"}}}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	router := gin.New()
	router.PATCH("/claude", h.ProviderKeys().PatchClaudeKey)
	response := performProxyConfigRequest(router, http.MethodPatch, "/claude", `{"match":"key","value":{"prefix":"changed"}}`)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "multiple") {
		t.Fatalf("status = %d, want ambiguous 400; body=%s", response.Code, response.Body.String())
	}
	if cfg.ClaudeKey[0].Prefix != "" || cfg.ClaudeKey[1].Prefix != "" {
		t.Fatalf("ambiguous patch modified entries: %#v", cfg.ClaudeKey)
	}
}

func TestOpenAICompatibilityDeleteRejectsAmbiguousName(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{
		{Name: "duplicate", BaseURL: "https://first.example"},
		{Name: "duplicate", BaseURL: "https://second.example"},
	}}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	router := gin.New()
	router.DELETE("/openai", h.ProviderKeys().DeleteOpenAICompat)
	response := performProxyConfigRequest(router, http.MethodDelete, "/openai?name=duplicate", "")
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "multiple") {
		t.Fatalf("status = %d, want ambiguous 400; body=%s", response.Code, response.Body.String())
	}
	if len(cfg.OpenAICompatibility) != 2 {
		t.Fatalf("ambiguous delete removed providers: %#v", cfg.OpenAICompatibility)
	}
}

func TestProviderProxyPasswordIsMaskedAndMaskedPatchIsPreserved(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("gemini-api-key: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{GeminiKey: []config.GeminiKey{{
		APIKey: "key", ProxyURL: "http://user:secret@proxy.example:8080",
	}}}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.GET("/gemini", h.ProviderKeys().GetGeminiKeys)
	router.PATCH("/gemini", h.ProviderKeys().PatchGeminiKey)
	router.PUT("/gemini", h.ProviderKeys().PutGeminiKeys)

	get := performProxyConfigRequest(router, http.MethodGet, "/gemini", "")
	if strings.Contains(get.Body.String(), "secret") || !strings.Contains(get.Body.String(), "********") {
		t.Fatalf("GET leaked proxy password: %s", get.Body.String())
	}
	patch := performProxyConfigRequest(router, http.MethodPatch, "/gemini", `{
		"index":0,
		"value":{"prefix":"group","proxy-url":"http://user:********@proxy.example:8080"}
	}`)
	if patch.Code != http.StatusOK {
		t.Fatalf("PATCH status = %d; body=%s", patch.Code, patch.Body.String())
	}
	if got := cfg.GeminiKey[0].ProxyURL; got != "http://user:secret@proxy.example:8080" {
		t.Fatalf("PATCH replaced proxy password: %q", got)
	}
	put := performProxyConfigRequest(router, http.MethodPut, "/gemini", `[{"api-key":"key","proxy-url":"http://user:********@proxy.example:8080"}]`)
	if put.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200; body=%s", put.Code, put.Body.String())
	}
	if got := cfg.GeminiKey[0].ProxyURL; got != "http://user:secret@proxy.example:8080" {
		t.Fatalf("PUT replaced proxy password: %q", got)
	}
	forcePatch := performProxyConfigRequest(router, http.MethodPatch, "/gemini?replace-masked-proxy=true", `{
		"index":0,
		"value":{"proxy-url":"http://user:********@proxy.example:8080"}
	}`)
	if forcePatch.Code != http.StatusOK {
		t.Fatalf("explicit PATCH status = %d; body=%s", forcePatch.Code, forcePatch.Body.String())
	}
	if got := cfg.GeminiKey[0].ProxyURL; got != "http://user:********@proxy.example:8080" {
		t.Fatalf("explicit PATCH proxy URL = %q", got)
	}
}

func TestProviderProxyMutationsRollBackOnPersistenceFailure(t *testing.T) {
	t.Run("put", func(t *testing.T) {
		cfg := &config.Config{GeminiKey: []config.GeminiKey{{
			APIKey: "old-key", ProxyURL: "http://user:secret@proxy.example:8080",
		}}}
		h := NewHandler(cfg, filepath.Join(t.TempDir(), "missing", "config.yaml"), nil)
		router := gin.New()
		router.PUT("/gemini", h.ProviderKeys().PutGeminiKeys)

		response := performProxyConfigRequest(router, http.MethodPut, "/gemini", `[{"api-key":"new-key"}]`)
		if response.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
		}
		if len(cfg.GeminiKey) != 1 || cfg.GeminiKey[0].APIKey != "old-key" || cfg.GeminiKey[0].ProxyURL != "http://user:secret@proxy.example:8080" {
			t.Fatalf("configuration was not rolled back: %#v", cfg.GeminiKey)
		}
	})

	t.Run("patch nested proxy", func(t *testing.T) {
		cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{
			Name:    "provider",
			BaseURL: "https://api.example",
			APIKeyEntries: []config.OpenAICompatibilityAPIKey{{
				APIKey: "key", ProxyURL: "http://user:secret@proxy.example:8080",
			}},
		}}}
		h := NewHandler(cfg, filepath.Join(t.TempDir(), "missing", "config.yaml"), nil)
		router := gin.New()
		router.PATCH("/openai", h.ProviderKeys().PatchOpenAICompat)

		response := performProxyConfigRequest(router, http.MethodPatch, "/openai", `{
			"index":0,
			"value":{"api-key-entries":[{"api-key":"key","proxy-url":"http://user:new-secret@proxy.example:8080"}]}
		}`)
		if response.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
		}
		entries := cfg.OpenAICompatibility[0].APIKeyEntries
		if len(entries) != 1 || entries[0].ProxyURL != "http://user:secret@proxy.example:8080" {
			t.Fatalf("configuration was not rolled back: %#v", entries)
		}
	})

	t.Run("delete", func(t *testing.T) {
		cfg := &config.Config{GeminiKey: []config.GeminiKey{{APIKey: "key"}}}
		h := NewHandler(cfg, filepath.Join(t.TempDir(), "missing", "config.yaml"), nil)
		router := gin.New()
		router.DELETE("/gemini", h.ProviderKeys().DeleteGeminiKey)

		response := performProxyConfigRequest(router, http.MethodDelete, "/gemini?index=0", "")
		if response.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body=%s", response.Code, response.Body.String())
		}
		if len(cfg.GeminiKey) != 1 || cfg.GeminiKey[0].APIKey != "key" {
			t.Fatalf("configuration was not rolled back: %#v", cfg.GeminiKey)
		}
	})
}

func TestProviderMaskedProxyRestoreRejectsAmbiguousCredentials(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("gemini-api-key: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{GeminiKey: []config.GeminiKey{
		{APIKey: "key", ProxyURL: "http://user:first@proxy.example:8080"},
		{APIKey: "key", ProxyURL: "http://user:second@proxy.example:8080"},
	}}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.PUT("/gemini", h.ProviderKeys().PutGeminiKeys)

	response := performProxyConfigRequest(router, http.MethodPut, "/gemini", `[
		{"api-key":"key","proxy-url":"http://user:********@proxy.example:8080"},
		{"api-key":"key","proxy-url":"http://user:********@proxy.example:8080"}
	]`)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "ambiguous") {
		t.Fatalf("response did not report ambiguity: %s", response.Body.String())
	}
	if cfg.GeminiKey[0].ProxyURL != "http://user:first@proxy.example:8080" || cfg.GeminiKey[1].ProxyURL != "http://user:second@proxy.example:8080" {
		t.Fatalf("ambiguous credentials were modified: %#v", cfg.GeminiKey)
	}
}

func performProxyConfigRequest(router http.Handler, method, target, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	router.ServeHTTP(recorder, request)
	return recorder
}

func TestProxyPoolManagementIgnoresRemovedMemorySwitch(t *testing.T) {
	gin.SetMode(gin.TestMode)
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if errWrite := os.WriteFile(configPath, []byte("proxy-pools: []\nproxy-rules: []\n"), 0o600); errWrite != nil {
		t.Fatalf("write config: %v", errWrite)
	}
	cfg := &config.Config{}
	h := NewHandler(cfg, configPath, nil)
	router := gin.New()
	router.POST("/proxy-pools", h.PostProxyPool)
	router.GET("/proxy-pools", h.GetProxyPools)
	router.PATCH("/proxy-pools/:name", h.PatchProxyPool)

	create := performProxyConfigRequest(router, http.MethodPost, "/proxy-pools", `{
		"name":"residential",
		"remember-credential-binding":true,
		"entries":[{"id":"node","url-template":"http://proxy.example:8080"}]
	}`)
	if create.Code != http.StatusOK || len(cfg.ProxyPools) != 1 {
		t.Fatalf("create spread pool status/config = %d/%#v; body=%s", create.Code, cfg.ProxyPools, create.Body.String())
	}

	patch := performProxyConfigRequest(router, http.MethodPatch, "/proxy-pools/residential", `{"remember-credential-binding":false}`)
	if patch.Code != http.StatusOK {
		t.Fatalf("patch spread pool status/config = %d/%#v; body=%s", patch.Code, cfg.ProxyPools[0], patch.Body.String())
	}
	get := performProxyConfigRequest(router, http.MethodGet, "/proxy-pools", "")
	if get.Code != http.StatusOK || strings.Contains(get.Body.String(), `"remember-credential-binding"`) {
		t.Fatalf("get spread pool response = %d %s", get.Code, get.Body.String())
	}
}
