package executor

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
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
					if value != "medium" || update != "disabled" || gjson.GetBytes(b, "tools.0.type").Str != "clock" {
						t.Fatalf("wrong effective mode: %s", b)
					}
				}
			})
		}
	}
}

func TestCodexEscapedConfigurationUpdateAtTransport(t *testing.T) {
	const payload = `{"input":[{"role":"user","content":"hi"},{"type":"configuration\u005fupdate","reasoning":{"effort":"high"}},{"role":"user","content":"after"}],"reasoning":{"effort":"low"}}`
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		for _, tc := range []struct {
			name, model, effort, update string
		}{
			{"native", "gpt-6.2-astra", "low", "high"},
			{"native-astra", "gpt-6.3-astra", "low", "high"},
			{"fold", "gpt-5.4", "high", ""},
			{"override", "gpt-6.2-astra", "medium", ""},
			{"suffix", "gpt-6.2-astra(medium)", "medium", ""},
		} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				cfg := &config.Config{}
				if tc.name == "override" {
					cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"reasoning.effort": "medium"}}}
				}
				body := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, []byte(payload), false, cfg, func(a *coreauth.Auth, r *core.Request, _ *core.Options) {
					r.Model = tc.model
					delete(a.Attributes, "api_key")
					a.Metadata = map[string]any{"access_token": "mock-oauth", "type": "codex"}
				})
				effort := gjson.GetBytes(body, "reasoning.effort").Str
				update := gjson.GetBytes(body, "input.1.reasoning.effort").Str
				if effort != tc.effort || update != tc.update {
					t.Fatalf("outbound effort=%q update=%q, want %q and %q", effort, update, tc.effort, tc.update)
				}
			})
		}
	}
}

func TestCodexWorkModePayloadDefaultsAtTransport(t *testing.T) {
	const update = `{"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		for _, tc := range []struct {
			name, model, input, effort, change string
		}{
			{"fold", "gpt-5.4", update, "medium", ""},
			{"native", "gpt-6.3-astra", update, "medium", ""},
			{"explicit", "gpt-6.3-astra", `{"reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`, "low", "disabled"},
		} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				cfg := &config.Config{}
				cfg.Payload.Default = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"reasoning.effort": "medium"}}}
				body := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, []byte(tc.input), false, cfg, func(_ *coreauth.Auth, r *core.Request, _ *core.Options) {
					r.Model = tc.model
				})
				root := gjson.GetBytes(body, "reasoning.effort").Str
				change := gjson.GetBytes(body, `input.#(type=="configuration_update").reasoning.effort`).Str
				if root != tc.effort || change != tc.change {
					t.Fatalf("outbound effort=%q update=%q, want %q and %q", root, change, tc.effort, tc.change)
				}
			})
		}
	}
}

func TestCodexPersistentHistoryAtTransport(t *testing.T) {
	const (
		clock    = `{"type":"namespace","name":"clock","tools":[{"type":"function","name":"curr_time"},{"type":"function","name":"sleep"}]}`
		reminder = `{"role":"developer","type":"message","content":[{"type":"input_text","text":"<current_time_reminder>It is 2026-06-17 17:34:15 UTC.</current_time_reminder>"}],"internal_chat_message_metadata_passthrough":{"content_item_kinds":["current_time.reminder"]}}`
		budget   = `{"role":"developer","type":"message","content":[{"type":"input_text","text":"<developer_instructions>Finish by 2026-06-18 17:34:15 UTC. This replaces the previous task deadline.</developer_instructions>"}]}`
		timeline = `{"type":"configuration_update","reasoning":{"effort":"disabled"}},` + reminder + `,` + budget + `,{"type":"function_call","namespace":"clock","name":"curr_time","arguments":"{}","call_id":"call_clock"},{"type":"function_call_output","call_id":"call_clock","output":"It is 2026-06-17 17:34:15 UTC."},{"type":"configuration_update","reasoning":{"effort":"max"}}`
		public   = `{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"}],"input":[{"type":"reasoning_deadline","deadline":"2026-12-16T00:00:00Z"},{"type":"current_time_reminder","current_time":"2026-12-15T00:00:00Z"},{"type":"clock_call","call_id":"call_clock"},{"type":"clock_call_output","call_id":"call_clock","output":"2026-12-15T00:00:01Z"},{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`
	)
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		for _, tc := range []struct {
			name, payload string
			lite          bool
		}{
			{"native", `{"reasoning":{"effort":"disabled"},"tools":[` + clock + `],"input":[` + timeline + `]}`, false},
			{"lite", `{"reasoning":{"effort":"high","context":"all_turns"},"input":[{"type":"additional_tools","role":"developer","tools":[` + clock + `]},` + timeline + `]}`, true},
			{"public", public, false},
		} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, []byte(tc.payload), tc.lite, nil, func(a *coreauth.Auth, r *core.Request, _ *core.Options) {
					r.Model = "gpt-6.3-astra"
					if tc.name != "public" {
						delete(a.Attributes, "api_key")
						a.Metadata = map[string]any{"access_token": "fixture", "codex_fingerprint_mode": "off"}
					}
				})
				for _, path := range []string{"reasoning", "input", "tools"} {
					if got, want := gjson.GetBytes(wire, path).Raw, gjson.Get(tc.payload, path).Raw; got != want {
						t.Errorf("%s = %s, want %s", path, got, want)
					}
				}
				if tc.lite && gjson.GetBytes(wire, "parallel_tool_calls").Raw != "false" {
					t.Fatal("Lite lost its parallel tool policy")
				}
			})
		}
	}
}

func TestCodexRenewalAndPayloadAuthorityAtTransport(t *testing.T) {
	const payload = `{"reasoning":{"effort":"high"},"input":[{"type":"configuration_update","reasoning":{"effort":"disabled","experimental":{"persistent":{"deadline":"24h"}}}},{"type":"function_call_output","call_id":"call_fixture","output":{"type":"configuration_update","reasoning":{"effort":"keep"}}}]}`
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		for _, policy := range []string{"override", "filter", "summary", "suffix"} {
			t.Run(transport+"/"+policy, func(t *testing.T) {
				model, root, update := "gpt-6.3-astra", "high", ""
				cfg := &config.Config{}
				models := []config.PayloadModelRule{{Name: "*", FromProtocol: "openai-response"}}
				switch policy {
				case "override":
					cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning.effort": root}}}
				case "filter":
					cfg.Payload.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{"reasoning.effort"}}}
					root = ""
				case "summary":
					cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning.summary": "auto"}}}
					update = "disabled"
				case "suffix":
					model += "(medium)"
					root = "medium"
				}
				wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, []byte(payload), false, cfg, func(_ *coreauth.Auth, r *core.Request, _ *core.Options) {
					r.Model = model
				})
				got := gjson.ParseBytes(wire)
				if got.Get("reasoning.effort").Str != root || got.Get("reasoning.effort").Exists() != (root != "") ||
					got.Get("input.0.reasoning.effort").Str != update || got.Get("input.0.reasoning.effort").Exists() != (update != "") ||
					got.Get("input.0.reasoning.experimental.persistent.deadline").Str != "24h" ||
					got.Get("input.1.output.reasoning.effort").Str != "keep" {
					t.Fatalf("effort policy changed renewal or nested data: %s", wire)
				}
			})
		}
	}
}

func TestCodexPublicDeadlineWithHistoricalEffortAtTransport(t *testing.T) {
	const timeline = `"input":[{"type":"configuration_update","reasoning":{"effort":"high"}},{"role":"user","content":"continue"},{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]`
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		t.Run(transport, func(t *testing.T) {
			payload := `{"tools":[{"type":"clock"}],` + timeline + `,"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}`
			if transport == "http" || transport == "stream" || transport == "compact" {
				payload += `,"previous_response_id":"resp_prior"`
			}
			wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, []byte(payload+"}"), false, nil, func(_ *coreauth.Auth, r *core.Request, _ *core.Options) {
				r.Model = "gpt-5.4"
			})
			got := gjson.ParseBytes(wire)
			if got.Get("reasoning.effort").Exists() || got.Get("reasoning.experimental.persistent.deadline").Str != "24h" ||
				got.Get("input.#").Int() != 2 || got.Get("input.1.reasoning.experimental.persistent.deadline").Str != "24h" ||
				got.Get("tools.0.type").Str != "clock" || got.Get("previous_response_id").Exists() != (transport == "http" || transport == "stream" || transport == "compact") {
				t.Fatalf("unexpected deadline replay: %s", wire)
			}
		})
	}
}

func TestCodexDynamicEffortAtTransport(t *testing.T) {
	const model = "codex-dynamic-effort-fixture"
	reg := registry.GetGlobalRegistry()
	defer reg.UnregisterClient(t.Name())
	for _, dynamic := range []bool{false, true} {
		reg.RegisterClient(t.Name(), "codex", []*registry.ModelInfo{{
			ID: model, SupportConfigurationUpdate: true,
			Thinking: &registry.ThinkingSupport{Levels: []string{"low", "high"}, Modes: []string{"persistent"}, DynamicAllowed: dynamic},
		}})
		want := "low"
		if dynamic {
			want = "auto"
		}
		for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
			t.Run(transport+"/"+want, func(t *testing.T) {
				const payload = `{"reasoning":{"effort":"disabled"},"input":[{"role":"user","content":"switch"},{"type":"configuration_update","reasoning":{"effort":"auto"}}]}`
				for _, suffix := range []string{"", "(auto)"} {
					wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, []byte(payload), false, nil, func(_ *coreauth.Auth, r *core.Request, _ *core.Options) {
						r.Model = model + suffix
					})
					root, update := "disabled", want
					if suffix != "" {
						root, update = want, ""
					}
					if gjson.GetBytes(wire, "reasoning.effort").Str != root || gjson.GetBytes(wire, "input.1.reasoning.effort").Str != update {
						t.Fatalf("suffix=%q: want baseline=%q update=%q, got %s", suffix, root, update, wire)
					}
				}
			})
		}
	}
}
