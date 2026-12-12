package executor

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestPayloadReplaceActualCodexTransport(t *testing.T) {
	for _, mode := range []string{"http", "stream", "compact", "websocket", "websocket-stream", "websocket-http-fallback"} {
		t.Run(mode, func(t *testing.T) {
			models := []config.PayloadModelRule{{Name: "gpt-*", FromProtocol: "responses"}}
			cfg := &config.Config{}
			cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"instructions": "before-42"}}}
			cfg.Payload.Replace = []config.PayloadReplaceRule{
				{Models: models, Target: config.PayloadReplaceTarget{Role: "system", All: true}, Replacements: []config.PayloadReplacement{{"pattern": "before-([0-9]+)", "replacement": "after-$1"}}},
				{Models: models, Target: config.PayloadReplaceTarget{Role: "user", Positions: []int{2}}, Replacements: []config.PayloadReplacement{{"user": "changed"}}},
				{Models: models, Target: config.PayloadReplaceTarget{Paths: []string{`tools.#(type=="function")#.description`}}, Replacements: []config.PayloadReplacement{{"old": "updated"}}},
			}
			cfg.SanitizePayloadRules()
			body := []byte(`{"instructions":"before","input":[{"role":"user","content":"user1"},{"role":"user","content":"user2"}],"tools":[{"type":"function","name":"fixture","description":"old","parameters":{"type":"object"}}]}`)
			wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, mode, body, false, cfg)
			root := gjson.ParseBytes(wire)
			if root.Get("instructions").Str != "after-42" || root.Get("input.0.content").Str != "user1" || root.Get("input.1.content").Str != "changed2" || root.Get("tools.0.description").Str != "updated" {
				t.Fatal(string(wire))
			}
			if mode == "compact" {
				return
			}
			chat := []byte(`{"messages":[{"role":"user","content":"user1"},{"role":"user","content":"user2"}]}`)
			wire = testCodexRequestControlsWire(t, translator.FormatOpenAI, mode, chat, false, cfg)
			if strings.Contains(string(wire), "after-42") || !strings.Contains(string(wire), "user2") {
				t.Fatal(string(wire))
			}
		})
	}
}

func TestPayloadReplaceBeforeCodexIdentitySync(t *testing.T) {
	cfg := &config.Config{Routing: config.RoutingConfig{SessionAffinity: true}, Codex: config.CodexConfig{IdentityConfuse: true}}
	cfg.Payload.Replace = []config.PayloadReplaceRule{{Models: []config.PayloadModelRule{{Name: "*", FromProtocol: "responses"}}, Target: config.PayloadReplaceTarget{Paths: []string{"client_metadata.session_id", "client_metadata.thread_id", "prompt_cache_key"}}, Replacements: []config.PayloadReplacement{{"before": "after"}}}}
	cfg.SanitizePayloadRules()
	cred := &auth.Auth{ID: t.Name(), Provider: "codex", Metadata: map[string]any{"access_token": "fixture", "codex_fingerprint_mode": "off"}}
	raw := []byte(`{"input":"test","prompt_cache_key":"before","client_metadata":{"session_id":"before","thread_id":"before"}}`)
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		want := helps.StableCodexIdentity(cred.ID, "conversation", "after")
		if got := gjson.GetBytes(body, "client_metadata.session_id").Str; got != want || got != r.Header.Get("Session-Id") || got != r.Header.Get("Thread-Id") {
			t.Errorf("got body %s, session=%q thread=%q want=%q", body, r.Header.Get("Session-Id"), r.Header.Get("Thread-Id"), want)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + `{"type":"response.completed","response":{"id":"r","output":[]}}` + "\n\n")), Request: r}, nil
	}))
	_, err := NewCodexExecutor(cfg).Execute(ctx, cred, core.Request{Model: "gpt-5.4", Payload: raw}, core.Options{SourceFormat: translator.FormatOpenAIResponse})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPayloadReplaceGeminiInteractionsWire(t *testing.T) {
	models := []config.PayloadModelRule{{Name: "*", Protocol: "interactions"}}
	cfg := &config.Config{}
	cfg.Payload.Replace = []config.PayloadReplaceRule{
		{Models: models, Target: config.PayloadReplaceTarget{Role: "system", All: true}, Replacements: []config.PayloadReplacement{{"before": "system"}}},
		{Models: models, Target: config.PayloadReplaceTarget{Role: "user", All: true}, Replacements: []config.PayloadReplacement{{"before": "user"}}},
		{Models: []config.PayloadModelRule{{Name: "*", Protocol: "interactions", FromProtocol: "responses"}}, Target: config.PayloadReplaceTarget{Role: "user", All: true}, Replacements: []config.PayloadReplacement{{"user": "translated"}}},
	}
	cfg.SanitizePayloadRules()
	exec := NewGeminiInteractionsExecutor(cfg)
	for _, tc := range []struct {
		source          translator.Format
		raw, path, want string
	}{
		{translator.FormatOpenAIResponse, `{"instructions":"before","input":"before"}`, "input.0.content.0.text", "translated"},
		{translator.FormatInteractions, `{"system_instruction":"before","input":"before"}`, "input", "user"},
	} {
		for _, stream := range []bool{false, true} {
			req := core.Request{Model: "fixture", Payload: []byte(tc.raw)}
			out, err := exec.buildInteractionsBody(t.Context(), req, core.Options{SourceFormat: tc.source}, stream)
			if err != nil || gjson.GetBytes(out, tc.path).Str != tc.want || gjson.GetBytes(out, "system_instruction").Str != "system" || string(req.Payload) != tc.raw {
				t.Errorf("source=%s stream=%v got %s err=%v", tc.source, stream, out, err)
			}
		}
	}
}
