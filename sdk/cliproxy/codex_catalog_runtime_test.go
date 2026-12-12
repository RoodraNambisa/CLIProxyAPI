package cliproxy

import (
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
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers/openai"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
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
	for _, label := range []string{"", "fixed"} {
		t.Run("label="+label, func(t *testing.T) {
			model := config.CodexModel{Name: "gpt-6.2-astra", Alias: "catalog-runtime", DisplayName: label}
			f := newCodexCatalogFixture(t, model)
			for _, enabled := range []bool{false, true, false} {
				model.SupportConfigurationUpdate = enabled
				next := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: f.credential.Attributes["base_url"], Models: []config.CodexModel{model}}}}
				if _, err := f.service.ApplyRuntimeConfig(t.Context(), next); err != nil {
					t.Fatal(err)
				}
				declared := f.entry(t, model.Alias).Get("supports_reasoning_effort_updates")
				wire := f.send(t, `{"model":"catalog-runtime","reasoning":{"effort":"low"},"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`)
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
			if entry.Get(`input_modalities.#(=="audio")`).Exists() || entry.Get(`experimental_supported_tools.#(=="clock")`).Exists() || entry.Get("use_responses_lite").Bool() || entry.Get("model_messages.persistent_turn_budget").Exists() {
				t.Fatal("public slug inherited unrelated capabilities")
			}
			if wire.Get("model").Str != tc.upstream || wire.Get("reasoning.effort").Str != level {
				t.Fatal("outbound request disagrees with catalog")
			}
		})
	}
}
