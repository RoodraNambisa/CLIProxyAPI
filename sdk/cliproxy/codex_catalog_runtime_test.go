package cliproxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers/openai"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

type codexCatalogFixture struct {
	service    *Service
	credential *auth.Auth
	router     *gin.Engine
	requests   chan []byte
}

func newCodexCatalogFixture(t *testing.T, model config.CodexModel) *codexCatalogFixture {
	t.Helper()
	f := &codexCatalogFixture{requests: make(chan []byte, 4), router: gin.New()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		f.requests <- body
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: "+`{"type":"response.completed","response":{"id":"resp_catalog","status":"completed","output":[]}}`+"\n\n")
	}))
	t.Cleanup(server.Close)
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: server.URL, Models: []config.CodexModel{model}}}}
	m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
	m.SetConfig(cfg)
	m.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
	a, err := m.Register(t.Context(), &auth.Auth{ID: t.Name(), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture", "auth_kind": "apikey"}})
	if err != nil {
		t.Fatal(err)
	}
	f.credential = a
	f.service = &Service{cfg: cfg, coreManager: m}
	f.service.registerModelsForAuth(a)
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
	base := handlers.NewBaseAPIHandlers(&cfg.SDKConfig, m)
	f.router.GET("/v1/models", openai.NewOpenAIAPIHandler(base).OpenAIModels)
	f.router.POST("/v1/responses", openai.NewOpenAIResponsesAPIHandler(base).Responses)
	return f
}

func (f *codexCatalogFixture) entry(t *testing.T, slug string) gjson.Result {
	t.Helper()
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models?client_version=0.177.1", nil))
	for _, entry := range gjson.GetBytes(rec.Body.Bytes(), "models").Array() {
		if entry.Get("slug").Str == slug {
			return entry
		}
	}
	t.Fatalf("missing model %q, HTTP %d", slug, rec.Code)
	return gjson.Result{}
}

func (f *codexCatalogFixture) send(t *testing.T, body string) gjson.Result {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	f.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HTTP %d: %.256s", rec.Code, rec.Body.String())
	}
	select {
	case b := <-f.requests:
		return gjson.ParseBytes(b)
	default:
		t.Fatal("request did not reach upstream")
		return gjson.Result{}
	}
}

func TestCodexCatalogUpdateFlagHotReload(t *testing.T) {
	for _, model := range []config.CodexModel{
		{Name: "gpt-6.2-astra", Alias: "catalog-runtime"},
		{Name: "gpt-6.2-astra", Alias: "catalog-runtime", DisplayName: "fixed"},
		{Name: "gpt-6.3-astra", Alias: "gpt-6.3-astra"},
	} {
		t.Run(model.Name+"/label="+model.DisplayName, func(t *testing.T) {
			f := newCodexCatalogFixture(t, model)
			for _, enabled := range []bool{false, true, false} {
				model.SupportConfigurationUpdate = enabled
				next := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: f.credential.Attributes["base_url"], Models: []config.CodexModel{model}}}}
				if _, err := f.service.ApplyRuntimeConfig(t.Context(), next); err != nil {
					t.Fatal(err)
				}
				declared := f.entry(t, model.Alias).Get("supports_reasoning_effort_updates")
				wire := f.send(t, fmt.Sprintf(`{"model":%q,"reasoning":{"effort":"low"},"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`, model.Alias))
				update := wire.Get("input.1.reasoning.effort").Str
				root := wire.Get("reasoning.effort").Str
				if !declared.Exists() || declared.Bool() != enabled || (enabled && (update != "high" || root != "low")) || (!enabled && (update != "" || root != "high")) {
					t.Fatalf("enabled=%t catalog=%v root=%q update=%q", enabled, declared, root, update)
				}
				current, ok := f.service.coreManager.GetByID(f.credential.ID)
				if !ok || current.RuntimeInstanceID() != f.credential.RuntimeInstanceID() {
					t.Fatal("model declaration retired credential")
				}
			}
		})
	}
}

func TestCodexCatalogDefaultReachesAliasedModel(t *testing.T) {
	for _, tc := range []struct {
		name, upstream, alias string
	}{
		{"named-collision", "gpt-5.4", "gpt-6.3-astra"},
		{"unknown-collision", "private-endpoint", "gpt-6.3-astra"},
		{"explicit-native-level", "gpt-5.4", "gpt-5.4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCodexCatalogFixture(t, config.CodexModel{
				Name: tc.upstream, Alias: tc.alias, DisplayName: "Local label",
				Thinking: &registry.ThinkingSupport{Levels: []string{"low"}},
			})
			entry := f.entry(t, tc.alias)
			level := entry.Get("default_reasoning_level").Str
			wire := f.send(t, fmt.Sprintf(`{"model":%q,"reasoning":{"effort":%q},"input":[{"role":"user","content":"hi"}]}`, tc.alias, level))
			if level != "low" || entry.Get("supported_reasoning_levels.#.effort").Raw != `["low"]` || entry.Get("display_name").Str != "Local label" {
				t.Fatalf("unexpected catalog label or effort: %s, %s", entry.Get("display_name"), entry.Get("supported_reasoning_levels.#.effort"))
			}
			if entry.Get("supports_reasoning_effort_updates").Bool() || entry.Get(`input_modalities.#(=="audio")`).Exists() || entry.Get(`experimental_supported_tools.#(=="clock")`).Exists() || entry.Get("use_responses_lite").Bool() || entry.Get("model_messages.persistent_turn_budget").Exists() {
				t.Fatal("public slug inherited unrelated capabilities")
			}
			if wire.Get("model").Str != tc.upstream || wire.Get("reasoning.effort").Str != level {
				t.Fatal("outbound request disagrees with catalog")
			}
		})
	}
}

func TestCodexCatalogMixedEffortSupportFollowsSelectedCredential(t *testing.T) {
	const slug = "gpt-6.3-astra"
	for _, prefer := range []string{"default", "custom"} {
		for _, last := range []string{"default", "custom"} {
			t.Run("prefer-"+prefer+"-last-"+last, func(t *testing.T) {
				f := &codexCatalogFixture{requests: make(chan []byte, 4), router: gin.New()}
				wirePath := make(chan string, 4)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
						return
					}
					wirePath <- r.URL.Path
					f.requests <- body
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"synthetic\",\"status\":\"completed\",\"output\":[]}}\n\n")
				}))
				t.Cleanup(server.Close)
				cfg := &config.Config{CodexKey: []config.CodexKey{
					{APIKey: "dummy-default", BaseURL: server.URL + "/default"},
					{APIKey: "dummy-custom", BaseURL: server.URL + "/custom", Models: []config.CodexModel{{Name: slug, Alias: slug, SupportConfigurationUpdate: false}}},
				}}
				m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
				m.SetConfig(cfg)
				m.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
				f.service = &Service{cfg: cfg, coreManager: m}
				order := []string{"default", "custom"}
				if last == "default" {
					order[0], order[1] = order[1], order[0]
				}
				for _, kind := range order {
					priority := "1"
					if kind == prefer {
						priority = "99"
					}
					a, err := m.Register(t.Context(), &auth.Auth{ID: t.Name() + kind, Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"priority": priority, "base_url": server.URL + "/" + kind, "api_key": "dummy-" + kind, "auth_kind": "apikey"}})
					if err != nil {
						t.Fatal(err)
					}
					f.service.registerModelsForAuth(a)
					t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
				}
				base := handlers.NewBaseAPIHandlers(&cfg.SDKConfig, m)
				f.router.GET("/v1/models", openai.NewOpenAIAPIHandler(base).OpenAIModels)
				f.router.POST("/v1/responses", openai.NewOpenAIResponsesAPIHandler(base).Responses)
				declared := f.entry(t, slug).Get("supports_reasoning_effort_updates")
				wire := f.send(t, `{"model":"gpt-6.3-astra","reasoning":{"effort":"low"},"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`)
				path := <-wirePath
				if !strings.HasPrefix(path, "/"+prefer+"/") {
					t.Fatalf("unintended path: %s", path)
				}
				own := registry.GetGlobalRegistry().GetModelCatalogForClient("openai", t.Name()+prefer).Metadata[slug]
				if own == nil {
					t.Fatal("missing selected model")
				}
				root, update := wire.Get("reasoning.effort").Str, wire.Get("input.1.reasoning.effort").Str
				if !declared.Exists() || declared.Bool() || own.SupportConfigurationUpdate != (prefer == "default") ||
					(prefer == "default" && (root != "low" || update != "high")) || (prefer == "custom" && (root != "high" || update != "")) {
					t.Fatalf("last=%s chosen=%s advertised=%v selectedCapability=%v root=%q update=%q", last, path, declared.Bool(), own.SupportConfigurationUpdate, root, update)
				}
			})
		}
	}
}

type catalogReloadExecutor struct {
	auth.ProviderExecutor
	duringPreparation bool
	beforeThinking    func(*auth.Auth)
}

func (*catalogReloadExecutor) Identifier() string { return "codex" }
func (e *catalogReloadExecutor) ShouldPrepareRequestAuth(a *auth.Auth) bool {
	if e.duringPreparation {
		e.beforeThinking(a)
	}
	return false
}
func (e *catalogReloadExecutor) PrepareRequestAuth(_ context.Context, a *auth.Auth) (*auth.Auth, error) {
	return a, nil
}

func (e *catalogReloadExecutor) Execute(ctx context.Context, a *auth.Auth, req core.Request, opts core.Options) (core.Response, error) {
	if !e.duringPreparation {
		e.beforeThinking(a)
	}
	out, err := helps.ApplyRequestThinking(req.Payload, req, opts, "openai-response", "codex", "codex")
	return core.Response{Payload: out}, err
}

func TestCodexCatalogSelectedModelSurvivesReload(t *testing.T) {
	for _, phase := range []string{"prepare", "execute"} {
		t.Run(phase, func(t *testing.T) { testSelectedCatalogReload(t, phase == "prepare") })
	}
}

func testSelectedCatalogReload(t *testing.T, duringPreparation bool) {
	t.Helper()
	const model = "gpt-6.3-astra"
	r := registry.GetGlobalRegistry()
	for _, on := range []bool{true, false} {
		m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
		m.SetConfig(&config.Config{})
		a, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: t.Name(), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"auth_kind": "oauth", "plan_type": "plus"}})
		if err != nil {
			t.Fatal(err)
		}
		own := registry.LookupStaticModelInfo(model)
		own.SupportConfigurationUpdate = on
		other := *own
		other.SupportConfigurationUpdate = !on
		r.RegisterClient(a.ID, "codex", []*registry.ModelInfo{own})
		r.RegisterClient("catalog-other", "codex", []*registry.ModelInfo{&other})
		t.Cleanup(func() { r.UnregisterClient(a.ID); r.UnregisterClient("catalog-other") })
		m.RefreshSchedulerEntry(a.ID)
		ex := &catalogReloadExecutor{duringPreparation: duringPreparation, beforeThinking: func(selected *auth.Auth) {
			if selected.ID != a.ID {
				t.Fatal("wrong selection")
			}
			// Reconcile the catalog after selection, keeping the same active installation.
			r.RegisterClientPreservingState(a.ID, "codex", []*registry.ModelInfo{{ID: "remaining"}})
		}}
		m.RegisterExecutor(ex)
		req := core.Request{Model: model, Payload: []byte(`{"model":"gpt-6.3-astra","reasoning":{"effort":"low"},"input":[{"role":"user","content":"a"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`)}
		response, err := m.Execute(t.Context(), []string{"codex"}, req, core.Options{SourceFormat: translator.FormatOpenAIResponse})
		if err != nil {
			t.Fatal(err)
		}
		root, update := gjson.GetBytes(response.Payload, "reasoning.effort").Str, gjson.GetBytes(response.Payload, "input.1.reasoning.effort").Str
		if on && (root != "low" || update != "high") || !on && (root != "high" || update != "") {
			t.Error("outbound body followed the other credential")
		}
	}
}
