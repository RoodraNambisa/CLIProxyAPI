package helps

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestTranslationKeepsAttemptModelAcrossCatalogRefresh(t *testing.T) {
	const model, id = "scoped-attempt-model", "same-credential"
	m := auth.NewManagerWithIsolatedModels(nil, nil, nil)
	a, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: id, Provider: "claude", Status: auth.StatusActive})
	if err != nil {
		t.Fatal(err)
	}
	adaptive := &registry.ModelInfo{ID: model, Type: "claude", Thinking: &registry.ThinkingSupport{Levels: []string{"high", "max"}}}
	manual := &registry.ModelInfo{ID: model, Type: "claude", Thinking: &registry.ThinkingSupport{Min: 1024, Max: 8192}}
	dir := m.ModelDirectory()
	dir.RegisterClient(id, a.Provider, []*registry.ModelInfo{adaptive})
	input := []byte(`{"model":"scoped-attempt-model","reasoning":{"effort":"high","summary":"auto"},"input":"sample"}`)
	req := core.Request{Model: model, Payload: input}
	first, err := m.PreviewCredentialRequest(a, req)
	if err != nil {
		t.Fatal(err)
	}
	dir.RegisterClient(id, a.Provider, []*registry.ModelInfo{manual})
	second, err := m.PreviewCredentialRequest(a, req)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		req  core.Request
		want string
	}{{first, "adaptive"}, {second, "enabled"}} {
		body, err := TranslateRequestWithCodexMultiAgentV2(t.Context(), nil, nil, translator.FormatOpenAIResponse, translator.FormatClaude, model, input, false, TranslationOptions(check.req))
		if err != nil {
			t.Fatal(err)
		}
		if got := gjson.GetBytes(body, "thinking.type").String(); got != check.want {
			t.Errorf("got thinking %q, want %q", got, check.want)
		}
	}
}
