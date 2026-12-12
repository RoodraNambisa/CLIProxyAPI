package executor

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCodexWorkModesAtTransport(t *testing.T) {
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		for _, kind := range []string{"oauth", "apikey", "public-deadline", "admin", "supported"} {
			t.Run(transport+"/"+kind, func(t *testing.T) {
				model := "gpt-6.3-astra"
				cfg := &config.Config{}
				input := []byte(`{"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":"disabled"}}],"reasoning":{"effort":"medium"},"tools":[{"type":"clock"}]}`)
				if kind == "supported" {
					model = "gpt-6.2-astra"
					input = []byte(`{"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":"high"}}],"reasoning":{"effort":"medium"}}`)
				}
				if kind == "public-deadline" {
					input = []byte(`{"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}],"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"}]}`)
				}
				if kind == "admin" {
					cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"reasoning.effort": "medium"}}}
				}
				b := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, input, false, cfg, func(auth *coreauth.Auth, r *core.Request, o *core.Options) {
					r.Model = model
					if kind == "oauth" {
						delete(auth.Attributes, "api_key")
						auth.Metadata = map[string]any{"access_token": "mock-oauth", "type": "codex"}
					}
				})
				value := gjson.GetBytes(b, "reasoning.effort").String()
				update := gjson.GetBytes(b, "input.1.reasoning.effort").String()
				switch kind {
				case "supported":
					if value != "medium" || update != "high" {
						t.Fatalf("capable target lost effort history: %s", b)
					}
				case "public-deadline":
					if value != "" || gjson.GetBytes(b, "reasoning.experimental.persistent.deadline").String() != "24h" || gjson.GetBytes(b, "input.1.reasoning.experimental.persistent.deadline").String() != "24h" || gjson.GetBytes(b, "tools.0.type").String() != "clock" {
						t.Fatalf("lost deadline: %s", b)
					}
				case "admin":
					if value != "medium" || update != "" {
						t.Fatalf("operator setting lost: %s", b)
					}
				default:
					if value != "disabled" || update != "" {
						t.Fatalf("wrong effective mode: %s", b)
					}
				}
			})
		}
	}
}
