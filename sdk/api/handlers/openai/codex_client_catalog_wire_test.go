package openai

import (
	"encoding/json"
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
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

// Compare the effective picker options with the selected route's actual wire effort.
func TestCodexClientCatalogWireEfforts(t *testing.T) {
	const alias = "picker-wire"
	const upstreamID = "gpt-6.3-astra"
	for _, tc := range []struct {
		name       string
		thinking   *registry.ThinkingSupport
		persistent bool
	}{
		{"discrete", &registry.ThinkingSupport{Levels: []string{"low", "high"}, Modes: []string{"ultra", "persistent"}}, true},
		{"hybrid", &registry.ThinkingSupport{Max: 4096, DynamicAllowed: true, Levels: []string{"medium"}, Modes: []string{"persistent"}}, true},
		{"budget", &registry.ThinkingSupport{Max: 4096, DynamicAllowed: true, Modes: []string{"persistent"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := make(chan []byte, 2)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				select {
				case wire <- body:
				default:
					t.Error("unexpected additional upstream request")
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+`{"type":"response.completed","response":{"id":"resp_catalog","status":"completed","output":[]}}`+"\n\n")
			}))
			defer upstream.Close()
			cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: upstream.URL,
				Models: []config.CodexModel{{Name: upstreamID, Alias: alias, Thinking: tc.thinking}}}}}
			manager := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			manager.SetConfig(cfg)
			manager.RegisterExecutor(executor.NewCodexExecutor(cfg))
			_, err := manager.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{
				ID: t.Name(), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct",
				Attributes: map[string]string{"api_key": "fixture", "base_url": upstream.URL, "auth_kind": "apikey"},
			})
			if err != nil {
				t.Fatal(err)
			}
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(t.Name(), "codex", []*registry.ModelInfo{{ID: alias, UpstreamID: upstreamID, Thinking: tc.thinking}})
			defer reg.UnregisterClient(t.Name())
			base := handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager)
			router := gin.New()
			router.GET("/v1/models", NewOpenAIAPIHandler(base).OpenAIModels)
			router.POST("/v1/responses", NewOpenAIResponsesAPIHandler(base).Responses)
			catalog := httptest.NewRecorder()
			router.ServeHTTP(catalog, httptest.NewRequest(http.MethodGet, "/v1/models?client_version=0.177.1", nil))
			entry := gjson.GetBytes(catalog.Body.Bytes(), `models.#(slug=="`+alias+`")`)
			if len(wire) != 0 {
				t.Fatal("catalog request contacted the upstream")
			}
			if !entry.Exists() || entry.Get(`supported_reasoning_levels.#(effort=="persistent")`).Exists() != tc.persistent ||
				entry.Get("model_messages.persistent_turn_budget").Exists() != tc.persistent {
				t.Fatalf("unexpected catalog for %s", tc.name)
			}
			if !tc.persistent {
				return
			}
			efforts := []string{"disabled"}
			if entry.Get(`supported_reasoning_levels.#(effort=="ultra")`).Exists() {
				efforts = append(efforts, entry.Get("multi_agent_reasoning_effort").Str)
			}
			for _, effort := range efforts {
				request := fmt.Sprintf(`{"model":%q,"reasoning":{"effort":%q},"input":[{"role":"user","content":"check"}]}`, alias, effort)
				w := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(request))
				req.Header.Set("Content-Type", "application/json")
				router.ServeHTTP(w, req)
				if w.Code != http.StatusOK || len(wire) != 1 {
					t.Fatalf("%s: HTTP %d upstream requests=%d %.180s", effort, w.Code, len(wire), w.Body.String())
				}
				body := gjson.ParseBytes(<-wire)
				if body.Get("model").Str != upstreamID || body.Get("reasoning.effort").Str != effort {
					t.Errorf("upstream model=%q effort=%q want %q", body.Get("model").Str, body.Get("reasoning.effort").Str, effort)
				}
			}
		})
	}
}

func TestCodexClientSharedUltraRoutes(t *testing.T) {
	const slug = "shared-effort-alias"
	const upstream = "gpt-6.3-astra"
	r := registry.GetGlobalRegistry()
	a, b := t.Name()+"/first", t.Name()+"/second"
	t.Cleanup(func() { r.UnregisterClient(a); r.UnregisterClient(b) })
	register := func(client string, levels ...string) {
		info := &registry.ModelInfo{ID: slug, UpstreamID: upstream, Thinking: &registry.ThinkingSupport{
			Levels: levels, Modes: []string{"ultra", "persistent"},
		}}
		r.RegisterClient(client, "codex", []*registry.ModelInfo{info, info})
	}
	check := func(state, target, want string, clients ...string) {
		t.Helper()
		assert := func(scope string, entry gjson.Result) {
			t.Helper()
			if !entry.Get(`supported_reasoning_levels.#(effort=="persistent")`).Exists() ||
				!entry.Get("model_messages.persistent_turn_budget").Exists() {
				t.Errorf("%s/%s: lost persistent mode", state, scope)
			}
			if strings.Contains(entry.Raw, t.Name()) {
				t.Fatal("catalog exposed a route identifier")
			}
			got := resolvedCatalogUltra(entry)
			if got != want {
				t.Errorf("%s/%s: Ultra resolves to %q, want %q", state, scope, got, want)
			}
			for _, client := range clients {
				info := r.CodexCatalogForAttempt(client).Model(slug, upstream)
				for _, effort := range []string{"disabled", got} {
					if effort == "" {
						continue
					}
					cfg := thinking.ThinkingConfig{Mode: thinking.ModeLevel, Level: thinking.ThinkingLevel(effort)}
					if _, err := thinking.ValidateConfig(cfg, info, "openai-response", "codex", false); err != nil {
						t.Errorf("%s/%s: advertised effort %q rejected by an eligible route", state, scope, effort)
					}
				}
			}
		}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models?client_version=0.177.1", nil)
		if target != "" {
			c.Set(sdkaccess.CredentialTargetAuthIDContextKey, target)
		}
		(&OpenAIAPIHandler{}).OpenAIModels(c)
		assert("HTTP", gjson.GetBytes(w.Body.Bytes(), `models.#(slug=="`+slug+`")`))
		if target == "" {
			raw, err := json.Marshal(CodexClientModelsResponseForClient([]map[string]any{{"id": slug}}, "0.177.1"))
			if err != nil {
				t.Fatal(err)
			}
			assert("SDK", gjson.GetBytes(raw, "models.0"))
		}
	}
	register(a, "low")
	register(b, "high")
	check("disjoint", "", "", a, b)
	check("target A", a, "low", a)
	check("target B", b, "high", b)
	r.SuspendClientModel(b, slug, "manual")
	check("suspended owner", "", "low", a)
	r.ResumeClientModel(b, slug)
	check("resumed", "", "", a, b)
	register(a, "low", "medium")
	register(b, "medium", "xhigh", "max")
	check("overlap", "", "medium", a, b)
	register(a, "medium", "low")
	check("reverse owner", "", "medium", a, b)
	register(a, "medium", "max")
	check("prefer common max", "", "max", a, b)
	register(a, "xhigh", "max")
	check("prefer common template override", "", "xhigh", a, b)
}
