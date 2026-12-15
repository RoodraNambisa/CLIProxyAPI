package executor

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCodexPersistentHTTPParent(t *testing.T) {
	const controls = `"model":"gpt-6.3-astra","tools":[{"type":"clock"}],"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}`
	const id = `"previous_response_id":"resp_prior",`
	const result = `{"type":"function_call_output","call_id":"c","output":"ok"}`
	const history = `{"type":"function_call","name":"f","call_id":"c","arguments":"{}"},`
	for _, transport := range []string{"http", "stream", "websocket-http-fallback"} {
		for _, tc := range []struct {
			name, extra, input             string
			oauth, override, store, parent bool
		}{
			{"stored", id + `"store":true,`, result, false, false, true, true},
			{"first", `"store":true,`, `{"role":"user","content":"start"}`, false, false, true, false},
			{"read_only", id + `"store":false,`, result, false, false, false, true},
			{"omitted", id, result, false, false, false, true},
			{"overridden", id + `"store":true,`, result, false, true, false, false},
			{"stateless_replay", id + `"store":true,`, history + result, true, false, false, false},
		} {
			if transport == "websocket-http-fallback" && tc.name != "first" {
				// A frame with a parent requires its original live socket.
				continue
			}
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				cfg := &config.Config{}
				if tc.override {
					models := []config.PayloadModelRule{{Name: "*"}}
					cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"store": false}}}
					cfg.Payload.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{"previous_response_id"}}}
				}
				body := []byte("{" + tc.extra + controls + `,"input":[` + tc.input + `],"safety_identifier":"remove","prompt_cache_retention":"remove"}`)
				original := bytes.Clone(body)
				read := captureCodexRequestUsage(t)
				wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, body, false, cfg, func(a *coreauth.Auth, r *core.Request, o *core.Options) {
					r.Model = "gpt-6.3-astra"
					if tc.oauth {
						delete(a.Attributes, "api_key")
						a.Metadata = map[string]any{"access_token": "local-only"}
					}
				})
				if !bytes.Equal(body, original) {
					t.Fatal("client input mutated")
				}
				raw := gjson.ParseBytes(wire)
				if (raw.Get("previous_response_id").Str == "resp_prior") != tc.parent || raw.Get("store").Bool() != tc.store ||
					raw.Get("safety_identifier").Exists() || raw.Get("prompt_cache_retention").Exists() ||
					raw.Get("reasoning.effort").Exists() || raw.Get("reasoning.experimental.persistent.deadline").Str != "24h" ||
					raw.Get("tools.0.type").Str != "clock" {
					t.Fatalf("unexpected HTTP controls: %s", wire)
				}
				record := read()
				if record.Persistent.Client != usage.PersistentResponses || record.Persistent.Outbound != usage.PersistentResponses || !record.Persistent.Sent || record.Execution.OutboundEffort != 0 {
					t.Fatalf("work evidence %+v %+v", record.Persistent, record.Execution)
				}
			})
		}
	}
}

func TestCodexPersistentStatelessNeedsHistory(t *testing.T) {
	const linked = `{"previous_response_id":"resp_prior","store":true,"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"input":[{"type":"function_call_output","output":"ok"}]}`
	_, _, err := prepareCodexHTTPContinuation(&coreauth.Auth{Provider: "codex"}, config.DefaultCodexBaseURL, translator.FormatOpenAIResponse, []byte(linked), nil)
	var result statusErr
	if !errors.As(err, &result) || result.StatusCode() != http.StatusBadRequest || !result.SkipAuthResult() || !strings.Contains(err.Error(), "previous_response_not_found") {
		t.Fatal(err)
	}
}

func TestCodexPersistentSocketNeverFallsBackWithParent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			t.Error("a connection-bound parent was replayed over HTTP")
		}
		w.WriteHeader(http.StatusUpgradeRequired)
	}))
	defer server.Close()
	auth := &coreauth.Auth{Provider: "codex", ID: t.Name(), ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
	req := core.Request{Model: "gpt-6.3-astra", Payload: []byte(`{"previous_response_id":"from-another-socket","input":[],"reasoning":{"effort":"disabled"}}`)}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse}
	c := NewCodexWebsocketsExecutor(&config.Config{})
	_, err := c.Execute(core.WithDownstreamWebsocket(t.Context()), auth, req, opts)
	var replay *core.UpstreamWebsocketReplayRequiredError
	if !errors.As(err, &replay) || !replay.SkipAuthResult() || replay.RetryOtherAuth() {
		t.Fatalf("want replay-required error, got %v", err)
	}
}
