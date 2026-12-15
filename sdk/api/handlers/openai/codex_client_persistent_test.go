package openai

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/tidwall/gjson"
)

func TestCodexClientPersistentCatalogScopeSwitch(t *testing.T) {
	const slug = "catalog-work-mode-alias"
	r := registry.GetGlobalRegistry()
	enabled, limited := t.Name()+"/enabled", t.Name()+"/limited"
	t.Cleanup(func() { r.UnregisterClient(enabled); r.UnregisterClient(limited) })
	full := registry.LookupStaticModelInfo("gpt-6.3-astra")
	full.UpstreamID, full.ID = full.ID, slug
	partial := &registry.ModelInfo{ID: slug, UpstreamID: full.UpstreamID,
		Thinking: &registry.ThinkingSupport{Levels: []string{"medium"}, Modes: []string{"ultra"}}}
	r.RegisterClient(limited, "codex", []*registry.ModelInfo{partial})
	r.RegisterClient(enabled, "codex", []*registry.ModelInfo{full})
	check := func(target, version string, persistent, ultra bool) {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models?client_version="+version, nil)
		if target != "" {
			c.Set(sdkaccess.CredentialTargetAuthIDContextKey, target)
		}
		(&OpenAIAPIHandler{}).OpenAIModels(c)
		if w.Code != http.StatusOK {
			t.Fatalf("catalog HTTP %d", w.Code)
		}
		entry := gjson.GetBytes(w.Body.Bytes(), `models.#(slug=="`+slug+`")`)
		assertPersistentCatalogEntry(t, entry, persistent, ultra)
		if target == "" {
			raw, err := json.Marshal(CodexClientModelsResponseForClient([]map[string]any{{"id": slug}}, version))
			if err != nil {
				t.Fatal(err)
			}
			assertPersistentCatalogEntry(t, gjson.GetBytes(raw, "models.0"), persistent, ultra)
		}
	}
	check("", "0.177.1", false, true)
	check(enabled, "0.177.1", true, true)
	check(limited, "0.177.1", false, true)
	check(enabled, "0.176.9", false, true)
	check(enabled, "0.143.9", false, false)
	check(enabled, "0.177.1", true, true)
	r.RegisterClient(limited, "other", []*registry.ModelInfo{partial})
	r.RegisterClient(enabled, "codex", []*registry.ModelInfo{full})
	check("", "0.177.1", false, false)
	r.SuspendClientModel(limited, slug, "manual")
	check("", "0.177.1", true, true)
}

func assertPersistentCatalogEntry(t *testing.T, entry gjson.Result, persistent, ultra bool) {
	t.Helper()
	levels := entry.Get("supported_reasoning_levels.#.effort")
	messages := entry.Get("model_messages")
	budget := messages.Get("persistent_turn_budget")
	if !entry.Exists() || entry.Get("default_reasoning_level").Str != "medium" ||
		levels.Get(`#(=="ultra")`).Exists() != ultra || levels.Get(`#(=="persistent")`).Exists() != persistent ||
		(messages.Get("persistent_instructions").Str != "") != persistent || budget.Exists() != persistent {
		t.Errorf("want persistent=%t ultra=%t, got levels=%s budget=%t instructions=%t", persistent, ultra,
			levels.Raw, budget.Exists(), messages.Get("persistent_instructions").Str != "")
	}
	if persistent && (budget.Get("budget_seconds").Raw != "86400" || budget.Get("refresh_interval_seconds").Raw != "43200") {
		t.Error("unexpected embedded turn budget or refresh interval")
	}
}

func TestCodexClientPersistentOptionalMessages(t *testing.T) {
	info := registry.LookupStaticModelInfo("gpt-6.3-astra")
	templates, _, err := loadCodexClientModelTemplates()
	if err != nil {
		t.Fatal(err)
	}
	for _, instructions := range []string{"missing", "null", "empty", "literal"} {
		for _, timed := range []bool{false, true} {
			entry := cloneCodexClientModelMap(templates[info.ID])
			messages := entry["model_messages"].(map[string]any)
			switch instructions {
			case "missing":
				delete(messages, "persistent_instructions")
			case "null":
				messages["persistent_instructions"] = nil
			case "empty":
				messages["persistent_instructions"] = ""
			case "literal":
				messages["persistent_instructions"] = " custom guidance "
			}
			if timed {
				messages["persistent_turn_budget"] = map[string]any{
					"instructions": "custom", "deadline_template": "Until {{ deadline }}",
					"budget_seconds": json.Number("3600"), "refresh_interval_seconds": json.Number("0"),
				}
			} else {
				delete(messages, "persistent_turn_budget")
			}
			original := cloneCodexClientModelMap(messages)
			applyCodexClientWorkModes(entry, info, true, true)
			sanitizeCodexClientReasoningMetadata(entry)
			raw, err := json.Marshal(entry["supported_reasoning_levels"])
			if err != nil || !gjson.GetBytes(raw, `#(effort=="persistent")`).Exists() ||
				!reflect.DeepEqual(original, entry["model_messages"]) {
				t.Errorf("instructions=%s timed=%t lost registered mode or changed catalog messages", instructions, timed)
			}
		}
	}
}

func TestCodexClientPersistentCustomEfforts(t *testing.T) {
	const slug = "gpt-6.3-astra"
	for _, tc := range []struct {
		name                  string
		levels, modes         []string
		wantLevels, wantUltra string
		wantBudget            bool
	}{
		{"dynamic alone", []string{"medium", "auto"}, nil, `["medium"]`, "", false},
		{"no selectable effort", []string{"auto"}, []string{"persistent"}, `[]`, "", false},
		{"ultra fallback", []string{"low", "high"}, []string{"ultra", "persistent"}, `["low","high","ultra","persistent"]`, "high", true},
		{"preserve supported override", []string{"low", "xhigh", "max"}, []string{"ultra", "persistent"}, `["low","xhigh","max","ultra","persistent"]`, "xhigh", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &registry.ModelInfo{ID: slug, Thinking: &registry.ThinkingSupport{
				Levels: tc.levels, Modes: tc.modes, DynamicAllowed: true,
			}}
			response := codexClientModelsResponseForClient([]map[string]any{{"id": slug}}, "0.177.1",
				func(string) []string { return []string{"codex"} }, false, func(string) *registry.ModelInfo { return info })
			raw, err := json.Marshal(response)
			if err != nil {
				t.Fatal(err)
			}
			entry := gjson.GetBytes(raw, "models.0")
			if got := entry.Get("supported_reasoning_levels.#.effort").Raw; got != tc.wantLevels {
				t.Errorf("levels=%s want %s", got, tc.wantLevels)
			}
			if entry.Get("model_messages.persistent_turn_budget").Exists() != tc.wantBudget {
				t.Error("turn budget disagrees with picker")
			}
			if tc.wantUltra != "" && entry.Get("multi_agent_reasoning_effort").Str != tc.wantUltra {
				t.Errorf("Ultra override=%q, want %q", entry.Get("multi_agent_reasoning_effort").Str, tc.wantUltra)
			}
		})
	}
}
