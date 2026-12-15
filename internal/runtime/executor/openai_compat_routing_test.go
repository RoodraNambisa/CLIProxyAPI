package executor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestOpenAICompatPreviousResponseNoFallback(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			calls := 0
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				data, err := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/responses" ||
					gjson.GetBytes(data, "previous_response_id").Str != "resp_parent" || gjson.GetBytes(data, "stream").Bool() != stream {
					t.Errorf("unexpected upstream request %s %s", r.Method, r.URL.Path)
				}
				return &http.Response{StatusCode: 404, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"previous_response_not_found","message":"missing parent"}}`))}, nil
			}))
			e := NewOpenAICompatExecutor("fixture", &config.Config{})
			auth := &coreauth.Auth{Attributes: map[string]string{"base_url": "https://fixture.invalid/v1"}}
			req := core.Request{Model: "fixture", Payload: []byte(`{"model":"fixture","previous_response_id":"resp_parent","input":"continue"}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: []byte(`{"model":"fixture","input":"old"}`)}
			var err error
			if stream {
				_, err = e.ExecuteStream(ctx, auth, req, opts)
			} else {
				_, err = e.Execute(ctx, auth, req, opts)
			}
			if calls != 1 || err == nil || !strings.Contains(err.Error(), "previous_response_not_found") {
				t.Fatalf("attempts=%d, err=%v", calls, err)
			}
		})
	}
}

func TestOpenAICompatWorkingRequestSelectsProtocol(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.OptimizeMultiAgentV2 = true
	e := NewOpenAICompatExecutor("fixture", cfg)
	for _, source := range []string{codexPlainAgentHistory, codexEncryptedAgentHistory} {
		for _, fields := range []string{`"previous_response_id":"resp_parent"`, compatPersistentSettings} {
			raw := []byte("{" + fields + "," + source[1:])
			req := core.Request{Model: "fixture", Payload: raw}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Headers: http.Header{"User-Agent": {"codex_cli_rs/0.177.1"}}}
			for _, stream := range []bool{false, true} {
				target, _, body, err := e.preparePayload(t.Context(), nil, req, opts, req.Model, raw, stream)
				if err != nil || target.endpoint != "/responses" || gjson.GetBytes(body, "input").Raw != gjson.Get(source, "input").Raw {
					t.Errorf("native history changed, target=%s, err=%v", target.endpoint, err)
				}
			}
		}
	}
	// A stale original is only a rule baseline. It must not choose the endpoint.
	p := []byte(`{"model":"bound-compat","input":"hello"}`)
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: []byte(`{"previous_response_id":"resp_old","input":"old"}`)}
	got := captureCompatPersistentRequest(t, core.Request{Model: "bound-compat", Payload: p}, opts, config.PayloadConfig{})
	if got.path != "/v1/chat/completions" || got.body.Get("messages.0.content").Str != "hello" {
		t.Fatalf("unexpected route %s", got.path)
	}
}

func TestOpenAICompatEffortBaselineIndependentOfStorage(t *testing.T) {
	const raw = `{"model":"bound-compat","input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`
	p := []byte(raw)
	rules := config.PayloadConfig{Default: []config.PayloadRule{{
		Models: []config.PayloadModelRule{{Name: "*", Protocol: "openai"}},
		Params: map[string]any{"reasoning_effort": "low"},
	}}}
	for _, tc := range []struct {
		name     string
		original []byte
	}{
		{"same", p}, {"copy", bytes.Clone(p)}, {"distinct", []byte(raw + " ")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: tc.original}
			got := captureCompatPersistentRequest(t, core.Request{Model: "bound-compat", Payload: p}, opts, rules)
			if got.path != "/v1/chat/completions" || got.body.Get("reasoning_effort").Str != "high" || string(p) != raw {
				t.Fatalf("effort=%q, want high for identical timeline", got.body.Get("reasoning_effort").Str)
			}
		})
	}
}

func TestOpenAICompatRenewalUsesSharedPayloadRules(t *testing.T) {
	const raw = `{"model":"bound-compat","tools":[{"type":"clock"}],"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}},{"type":"function_call_output","call_id":"call_1","output":"ok"},{"type":"configuration\u005fupdate","reasoning":{"experimental":{"persistent":{"deadline":"2\u0034h"}}}}]}`
	rules := config.PayloadConfig{Default: []config.PayloadRule{{
		Models: []config.PayloadModelRule{{Name: "bound-compat", Protocol: "openai-response"}},
		Params: map[string]any{"reasoning.effort": "low", "metadata.keep": true},
	}}}
	for _, mode := range []string{"http", "sse", "compact"} {
		t.Run(mode, func(t *testing.T) {
			req := core.Request{Model: "bound-compat", Payload: []byte(raw)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: []byte(`{"reasoning":{"effort":"high"},"input":"old"}`), Stream: mode == "sse"}
			path := "/v1/responses"
			if mode == "compact" {
				opts.Alt = "responses/compact"
				path += "/compact"
			}
			got := captureCompatPersistentRequest(t, req, opts, rules)
			if got.path != path || got.body.Get("reasoning.effort").Exists() || !got.body.Get("metadata.keep").Bool() ||
				got.body.Get("input.#").Int() != 2 || got.body.Get("input.0.call_id").Str != "call_1" ||
				got.body.Get("input.1.reasoning.experimental.persistent.deadline").Str != "24h" || string(req.Payload) != raw {
				t.Fatalf("unexpected renewal result on %s: %s", got.path, got.body.Raw)
			}
		})
	}
}

func TestOpenAICompatDynamicSuffixOnWire(t *testing.T) {
	for _, suffix := range []string{"auto", "-1"} {
		for _, stream := range []bool{false, true} {
			for _, source := range []translator.Format{translator.FormatOpenAI, translator.FormatOpenAIResponse} {
				t.Run(fmt.Sprintf("%s/%s/stream=%t", source, suffix, stream), func(t *testing.T) {
					p := compatCapabilityPayload(source, "high")
					if source == translator.FormatOpenAIResponse {
						p = []byte(`{"model":"bound-compat","input":[{"type":"configuration_update","reasoning":{"effort":"high"}},{"role":"user","content":"hi"}]}`)
					}
					opts := core.Options{SourceFormat: source, Stream: stream, OriginalRequest: p}
					if stream && source == translator.FormatOpenAI {
						p = []byte(`{"model":"bound-compat","stream":true,"reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`)
						opts.OriginalRequest = p
					}
					got := captureCompatPersistentRequest(t, core.Request{Model: "bound-compat(" + suffix + ")", Payload: p}, opts, config.PayloadConfig{}, "low", "medium", "high", "auto")
					if got.path != "/v1/chat/completions" || got.body.Get("reasoning_effort").Str != "auto" || got.body.Get("stream_options.include_usage").Bool() != stream {
						t.Fatalf("target=%s effort=%q include_usage=%t", got.path, got.body.Get("reasoning_effort").Str, got.body.Get("stream_options.include_usage").Bool())
					}
				})
			}
		}
	}
}

func TestOpenAICompatUsesRegisteredRequestTransform(t *testing.T) {
	// The process-wide registry has no unregister operation.
	const child = "CPA_TEST_OPENAI_COMPAT_REQUEST_TRANSFORM"
	if os.Getenv(child) != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestOpenAICompatUsesRegisteredRequestTransform$")
		cmd.Env = append(os.Environ(), child+"=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated translator test failed: %v\n%s", err, output)
		}
		return
	}
	calls := 0
	translator.Register(translator.FormatOpenAIResponse, translator.FormatOpenAI, func(model string, payload []byte, stream bool) []byte {
		calls++
		return []byte(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"registered"}],"stream":%t}`, model, stream))
	}, translator.ResponseTransform{})
	e := NewOpenAICompatExecutor("fixture", &config.Config{})
	for _, stream := range []bool{false, true} {
		p := []byte(`{"model":"alias","input":"original"}`)
		req := core.Request{Model: "fixture", Payload: p}
		opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: bytes.Clone(p)}
		calls = 0
		target, baseline, body, err := e.preparePayload(t.Context(), nil, req, opts, req.Model, opts.OriginalRequest, stream)
		if err != nil || target.endpoint != "/chat/completions" || calls != 1 || !bytes.Equal(body, baseline) ||
			gjson.GetBytes(body, "messages.0.content").Str != "registered" || gjson.GetBytes(body, "stream").Bool() != stream {
			t.Errorf("target=%s registered calls=%d err=%v", target.endpoint, calls, err)
		}
	}
}
