package cliproxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/openai/chat-completions"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestPayloadReplaceHotReloadAtProvider(t *testing.T) {
	captured := make(chan string, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		captured <- gjson.GetBytes(body, "input.0.content.0.text").Str
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: "+`{"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}`+"\n\n")
	}))
	defer server.Close()
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: server.URL, Models: []config.CodexModel{{Name: "gpt-5.4", Alias: "replace-alias"}}}}}
	m := auth.NewManager(nil, nil, nil)
	m.SetConfig(cfg)
	cred, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: t.Name(), Status: auth.StatusActive, Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"auth_kind": "apikey", "api_key": "fixture", "base_url": server.URL}})
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{coreManager: m, cfg: cfg}
	s.registerModelsForAuth(cred)
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(cred.ID) })
	raw := []byte(`{"messages":[{"role":"user","content":"hello"}]}`)
	req := core.Request{Model: "replace-alias", Payload: raw}
	opts := core.Options{SourceFormat: translator.FormatOpenAI, OriginalRequest: raw}
	for _, want := range []string{"one", "two", "hello"} {
		next := *cfg
		if want != "hello" {
			next.Payload.Replace = []config.PayloadReplaceRule{{Models: []config.PayloadModelRule{{Name: "replace-alias", Protocol: "codex", FromProtocol: "openai"}}, Target: config.PayloadReplaceTarget{Role: "user", All: true}, Replacements: []config.PayloadReplacement{{"pattern": "^hello$", "replacement": want}}}}
		}
		if result, errApply := s.ApplyRuntimeConfig(t.Context(), &next); errApply != nil || result.RestartRequired {
			t.Fatalf("%+v %v", result, errApply)
		}
		if want != "hello" {
			next.Payload.Replace[0].Replacements[0]["replacement"] = "mutated"
		}
		if _, err = m.Execute(t.Context(), []string{"codex"}, req, opts); err != nil {
			t.Fatal(err)
		}
		if got := <-captured; got != want {
			t.Fatalf("wire=%q want %q", got, want)
		}
	}
}
