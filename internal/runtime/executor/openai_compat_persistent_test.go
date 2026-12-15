package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

const compatPersistentSettings = `"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"},{"type":"function","name":"check","parameters":{"type":"object"}}]`

func BenchmarkOpenAICompatPersistentForwarding(b *testing.B) {
	ctx := context.WithValue(b.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		data := `{"id":"resp_test","object":"response","status":"completed","output":[]}`
		if r.URL.Path == "/v1/chat/completions" {
			data = `{"id":"chatcmpl_test","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(data))}, nil
	}))
	exec := NewOpenAICompatExecutor("persistent-fixture", &config.Config{})
	auth := &coreauth.Auth{Attributes: map[string]string{"base_url": "https://persistent-fixture.invalid/v1"}}
	for _, tc := range []struct{ name, settings string }{{"ordinary", ""}, {"persistent", "," + compatPersistentSettings}} {
		b.Run(tc.name, func(b *testing.B) {
			payload := []byte(`{"model":"fixture","input":[{"role":"user","content":"` + strings.Repeat("a", 256<<10) + `"}]` + tc.settings + `}`)
			req := core.Request{Model: "fixture", Payload: payload}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: payload}
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			for b.Loop() {
				if _, err := exec.Execute(ctx, auth, req, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type compatPersistentRequest struct {
	path string
	body gjson.Result
}

func captureCompatPersistentRequest(t *testing.T, req core.Request, opts core.Options, rules config.PayloadConfig, levels ...string) compatPersistentRequest {
	t.Helper()
	var calls atomic.Int32
	requests := make(chan compatPersistentRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) != 1 || r.Method != http.MethodPost {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || !gjson.ValidBytes(body) {
			t.Errorf("invalid upstream request: %s (%v)", body, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		requests <- compatPersistentRequest{r.URL.Path, gjson.ParseBytes(body)}
		if opts.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			if r.URL.Path == "/v1/responses" {
				_, _ = io.WriteString(w, "event: response.completed\ndata: "+`{"type":"response.completed","response":{"id":"resp_new","status":"completed","output":[]}}`+"\n\n")
			} else {
				_, _ = io.WriteString(w, "data: "+`{"id":"chatcmpl_test","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/responses/compact":
			_, _ = io.WriteString(w, `{"id":"resp_new","object":"response.compaction","output":[]}`)
		case "/v1/responses":
			_, _ = io.WriteString(w, `{"id":"resp_new","object":"response","status":"completed","output":[]}`)
		default:
			_, _ = io.WriteString(w, `{"id":"chatcmpl_test","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
		}
	}))
	t.Cleanup(server.Close)
	if len(levels) == 0 {
		levels = []string{"low", "medium", "high"}
	}
	manager := compatCapabilityManager(t, server.URL+"/v1", rules, levels)
	providers := []string{"capability-compat"}
	if opts.Stream {
		result, err := manager.ExecuteStream(t.Context(), providers, req, opts)
		if err != nil {
			t.Fatal(err)
		}
		var stream strings.Builder
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				t.Fatal(chunk.Err)
			}
			stream.Write(chunk.Payload)
		}
		if opts.SourceFormat == translator.FormatOpenAIResponse && !strings.Contains(stream.String(), "response.completed") {
			t.Fatalf("missing Responses terminal: %s", stream.String())
		}
	} else if _, err := manager.Execute(t.Context(), providers, req, opts); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || len(requests) != 1 {
		t.Fatalf("upstream attempts = %d, want 1", calls.Load())
	}
	return <-requests
}

func TestOpenAICompatPersistentRequests(t *testing.T) {
	const toolResult = `{"type":"function_call_output","call_id":"call_tool","output":"ok"}`
	const renewal = `{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`
	for _, tc := range []struct{ name, fields string }{
		{"start", compatPersistentSettings + `,"input":"plan"`},
		{"previous-only", `"previous_response_id":"resp_prev","input":[` + toolResult + `]`},
		{"previous-and-clock", `"tools":[{"type":"clock"}],"previous_response_id":"resp_prev","input":"hi"`},
		{"escaped-previous", `"previous\u005fresponse_id":"resp_prev","store":false,"input":"continue"`},
		{"stored", compatPersistentSettings + `,"instructions":"continue","previous_response_id":"resp_prev","input":[` + toolResult + `]`},
		{"renewal", compatPersistentSettings + `,"previous_response_id":"resp_prev","input":[` + toolResult + `,` + renewal + `]`},
		{"renewal-only", `"tools":[{"type":"clock"}],"previous_response_id":"resp_prev","input":[` + toolResult + `,` + renewal + `]`},
		{"replay", compatPersistentSettings + `,"store":false,"include":["reasoning.encrypted_content"],"input":[{"role":"user","content":"plan"},{"type":"reasoning_deadline","deadline":"2026-12-16T00:00:00Z"},{"type":"current_time_reminder","current_time":"2026-12-15T00:00:00Z"},{"type":"clock_call","call_id":"call_clock"},{"type":"clock_call_output","call_id":"call_clock","output":"2026-12-15T00:00:01Z"},{"type":"reasoning","encrypted_content":"fixture"},{"type":"message","role":"assistant","phase":"commentary","content":"checking"},{"type":"function_call","call_id":"call_tool","name":"check","arguments":"{}"},` + toolResult + `]`},
	} {
		for _, mode := range []string{"http", "sse", "compact"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: mode == "sse"}
				path := "/v1/responses"
				if mode == "compact" {
					opts.Alt = "responses/compact"
					path += "/compact"
				}
				stream := "false"
				if opts.Stream {
					stream = "true"
				}
				payload := []byte(`{"model":"bound-compat","stream":` + stream + `,` + tc.fields + `}`)
				opts.OriginalRequest = payload
				got := captureCompatPersistentRequest(t, core.Request{Model: "bound-compat", Payload: payload}, opts, config.PayloadConfig{})
				if got.path != path || got.body.Get("model").Str != "private-compat" || got.body.Get("messages").Exists() || got.body.Get("reasoning_effort").Exists() || got.body.Get("stream_options").Exists() {
					t.Fatalf("expected native %s with no Chat fields, got %s %s", path, got.path, got.body.Raw)
				}
				if mode == "compact" {
					stream = ""
				}
				if got.body.Get("stream").Raw != stream {
					t.Errorf("stream = %s, want %s", got.body.Get("stream").Raw, stream)
				}
				for _, key := range []string{"reasoning", "tools", "previous_response_id", "input", "store", "include", "instructions"} {
					if want := gjson.GetBytes(payload, key).Raw; got.body.Get(key).Raw != want {
						t.Errorf("%s = %s, want %s", key, got.body.Get(key).Raw, want)
					}
				}
			})
		}
	}
}

func TestOpenAICompatPersistentChatFallback(t *testing.T) {
	for _, tc := range []struct {
		name         string
		source       translator.Format
		fields, want string
	}{
		{"chat", translator.FormatOpenAI, `"reasoning_effort":"medium","messages":[{"role":"user","content":"hi"}]`, "medium"},
		{"explicit-chat-extension", translator.FormatOpenAI, compatPersistentSettings + `,"messages":[{"role":"user","content":"hi"}]`, ""},
		{"ordinary", translator.FormatOpenAIResponse, `"input":"hi","reasoning":{"effort":"high"}`, "high"},
		{"update", translator.FormatOpenAIResponse, `"reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"medium"}},{"type":"configuration_update","reasoning":{"effort":"high"}},{"type":"configuration_update","reasoning":{"effort":" "}},{"role":"user","content":"hi"}]`, "high"},
		{"no-deadline", translator.FormatOpenAIResponse, `"tools":[{"type":"clock"}],"input":"hi"`, ""},
		{"null-parent", translator.FormatOpenAIResponse, `"previous_response_id":null,"input":"hi"`, ""},
		{"blank-parent", translator.FormatOpenAIResponse, `"previous_response_id":"  ","input":"hi"`, ""},
		{"nested-parent", translator.FormatOpenAIResponse, `"metadata":{"previous_response_id":"resp_prev"},"input":"hi"`, ""},
		{"explicit-chat-parent", translator.FormatOpenAI, `"previous_response_id":"resp_prev","messages":[{"role":"user","content":"hi"}]`, ""},
		{"nested", translator.FormatOpenAIResponse, `"input":[{"role":"user","content":"configuration_update"},{"type":"function_call","name":"check","arguments":{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}}],"metadata":{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`, ""},
	} {
		for _, mode := range []string{"http", "sse"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				stream := mode == "sse"
				fields := tc.fields
				if stream {
					fields += `,"stream":true`
				}
				payload := []byte(`{"model":"bound-compat",` + fields + `}`)
				opts := core.Options{SourceFormat: tc.source, Stream: stream, OriginalRequest: payload}
				got := captureCompatPersistentRequest(t, core.Request{Model: "bound-compat", Payload: payload}, opts, config.PayloadConfig{})
				if got.path != "/v1/chat/completions" || !got.body.Get("messages").IsArray() || got.body.Get("input").Exists() || got.body.Get("reasoning_effort").Str != tc.want || got.body.Get("stream").Bool() != stream {
					t.Fatalf("expected Chat effort %q, got %s %s", tc.want, got.path, got.body.Raw)
				}
				if tc.source == translator.FormatOpenAI && (got.body.Get("tools").Raw != gjson.GetBytes(payload, "tools").Raw || got.body.Get("reasoning").Raw != gjson.GetBytes(payload, "reasoning").Raw) {
					t.Errorf("explicit Chat fields changed: %s", got.body.Raw)
				}
			})
		}
	}
}

func TestOpenAICompatCompactRenewalEffortAuthority(t *testing.T) {
	for _, policy := range []string{"fallback", "override", "filter", "suffix"} {
		t.Run(policy, func(t *testing.T) {
			req := core.Request{Model: "bound-compat", Payload: []byte(`{"model":"bound-compat","input":[{"type":"configuration_update","reasoning":{"effort":"high","experimental":{"persistent":{"deadline":"24h"}}}},{"role":"user","content":"continue"}],"reasoning":{"effort":"low"},"previous_response_id":"resp_old","stream":false}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Alt: "responses/compact", OriginalRequest: req.Payload}
			rules := config.PayloadConfig{}
			models := []config.PayloadModelRule{{Name: "bound-compat", Protocol: "openai-response"}}
			want := `"high"`
			switch policy {
			case "override":
				rules.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning.effort": "low"}}}
				want = `"low"`
			case "filter":
				rules.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{"reasoning.effort"}}}
				want = ""
			case "suffix":
				req.Model += "(medium)"
				want = `"medium"`
			}
			got := captureCompatPersistentRequest(t, req, opts, rules)
			if got.path != "/v1/responses/compact" || got.body.Get("stream").Exists() || got.body.Get("previous_response_id").Str != "resp_old" || got.body.Get("input.0.reasoning.experimental.persistent.deadline").Str != "24h" || got.body.Get("input.0.reasoning.effort").Exists() || got.body.Get("reasoning.effort").Raw != want {
				t.Fatalf("want effort %q with renewal intact, got %s %s", want, got.path, got.body.Raw)
			}
		})
	}
}

func TestOpenAICompatPersistentPayloadRules(t *testing.T) {
	const current = `{"model":"bound-compat",` + compatPersistentSettings + `,"previous_response_id":"resp_prev","input":[{"type":"function_call_output","call_id":"call_tool","output":"ok"},{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`
	for _, mode := range []string{"http", "sse", "compact"} {
		for _, policy := range []string{"stale-effort", "override", "filter"} {
			t.Run(mode+"/"+policy, func(t *testing.T) {
				req := core.Request{Model: "bound-compat", Payload: []byte(current)}
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: mode == "sse", OriginalRequest: req.Payload}
				if mode == "compact" {
					opts.Alt = "responses/compact"
				}
				models := []config.PayloadModelRule{{Name: "bound-compat", FromProtocol: "openai-response", Protocol: "openai-response"}}
				rules := config.PayloadConfig{}
				previous, deadline, summary := "resp_prev", "24h", ""
				switch policy {
				case "stale-effort":
					opts.OriginalRequest = []byte(`{"model":"bound-compat","input":"prior","reasoning":{"effort":"low"}}`)
				case "override":
					previous, summary = "resp_override", "concise"
					rules.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"previous_response_id": previous, "reasoning.summary": summary}}}
				case "filter":
					previous, deadline = "", ""
					rules.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{"previous_response_id", "reasoning.experimental.persistent", "input.1.reasoning.experimental.persistent", "tools.0", "reasoning.effort"}}}
				}
				got := captureCompatPersistentRequest(t, req, opts, rules)
				if got.body.Get("previous_response_id").Str != previous || got.body.Get("reasoning.experimental.persistent.deadline").Str != deadline || got.body.Get("input.1.reasoning.experimental.persistent.deadline").Str != deadline || got.body.Get("reasoning.effort").Exists() || got.body.Get("reasoning.summary").Str != summary || got.body.Get(`tools.#(type=="clock")`).Exists() != (policy != "filter") || got.body.Get("stream").Bool() != opts.Stream || string(req.Payload) != current {
					t.Fatalf("unexpected policy result on %s: %s", got.path, got.body.Raw)
				}
			})
		}
	}
}

func TestOpenAICompatPersistentSSETerminals(t *testing.T) {
	const first = "id: 1\nevent: response.created\ndata: " + `{"type":"response.created","response":{"id":"resp_new","status":"in_progress"}}` + "\n\n"
	const expired = "event: response.incomplete\ndata: " + `{"type":"response.incomplete","response":{"id":"resp_new","status":"incomplete","incomplete_details":{"reason":"reasoning_deadline_exceeded"}}}` + "\n\n"
	for _, tc := range []struct {
		name, tail, want, wantErr string
	}{
		{"expired", expired + "data: [DONE]\n\n", first + expired, ""},
		{"eof", "", first, "without a successful terminal event"},
		{"done", "data: [DONE]\n\n", first, "without a successful terminal event"},
		{"failed", "event: response.failed\ndata: " + `{"type":"response.failed","response":{"error":{"message":"fixture failure"}}}` + "\n\n", first, "fixture failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
				if r.URL.Path != "/v1/responses" || r.Header.Get("Accept") != "text/event-stream" {
					t.Errorf("unexpected stream request: %s", r.URL.Path)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(first + tc.tail))}, nil
			}))
			exec := NewOpenAICompatExecutor("persistent-fixture", &config.Config{})
			auth := &coreauth.Auth{Attributes: map[string]string{"base_url": "https://persistent-fixture.invalid/v1"}}
			req := core.Request{Model: "fixture", Payload: []byte(`{"model":"fixture","input":"test",` + compatPersistentSettings + `}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.StreamTerminalMarkerMetadataKey: true}}
			resp, err := exec.ExecuteStream(ctx, auth, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			var content strings.Builder
			var failures, markers int
			for chunk := range resp.Chunks {
				if core.IsSuccessfulStreamTerminalChunk(chunk) {
					markers++
					continue
				}
				if chunk.Err != nil {
					failures++
					if tc.wantErr == "" || !strings.Contains(chunk.Err.Error(), tc.wantErr) {
						t.Errorf("unexpected stream error: %v", chunk.Err)
					}
				}
				content.Write(chunk.Payload)
			}
			if calls != 1 || content.String() != tc.want || markers+failures != 1 || (failures == 1) != (tc.wantErr != "") {
				t.Fatalf("calls=%d markers=%d failures=%d output=%q", calls, markers, failures, content.String())
			}
		})
	}
}

func TestOpenAICompatPersistentNoRetryOnRejection(t *testing.T) {
	for _, mode := range []string{"http", "sse"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
				if r.URL.Path != "/v1/responses" {
					t.Errorf("unexpected route %s", r.URL.Path)
				}
				return &http.Response{StatusCode: http.StatusBadRequest, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"expired deadline"}}`))}, nil
			}))
			exec := NewOpenAICompatExecutor("persistent-fixture", &config.Config{})
			auth := &coreauth.Auth{Attributes: map[string]string{"base_url": "https://persistent-fixture.invalid/v1"}}
			req := core.Request{Model: "fixture", Payload: []byte(`{"model":"fixture",` + compatPersistentSettings + `,"previous_response_id":"resp_prev","input":[{"type":"function_call_output","call_id":"call_tool","output":"ok"}]}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: mode == "sse"}
			var err error
			if opts.Stream {
				_, err = exec.ExecuteStream(ctx, auth, req, opts)
			} else {
				_, err = exec.Execute(ctx, auth, req, opts)
			}
			var status interface{ StatusCode() int }
			if calls != 1 || !errors.As(err, &status) || status.StatusCode() != http.StatusBadRequest || !strings.Contains(err.Error(), "expired deadline") {
				t.Fatalf("calls=%d, err=%v", calls, err)
			}
		})
	}
}

func TestOpenAICompatPersistentChatUpdatePolicy(t *testing.T) {
	const current = `{"model":"bound-compat","reasoning":{"effort":"low"},"input":[{"role":"user","content":"hi"},{"type":"configuration_update","reasoning":{"effort":" HIGH "}}]}`
	for _, policy := range []string{"current", "override", "filter", "suffix"} {
		t.Run(policy, func(t *testing.T) {
			req := core.Request{Model: "bound-compat", Payload: []byte(current)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: []byte(`{"model":"bound-compat","reasoning":{"effort":"medium"},"input":"hi"}`)}
			rules := config.PayloadConfig{}
			models := []config.PayloadModelRule{{Name: "bound-compat", Protocol: "openai", FromProtocol: "openai-response"}}
			want := `"high"`
			switch policy {
			case "override", "suffix":
				rules.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning_effort": "low"}}}
				want = `"low"`
				if policy == "suffix" {
					req.Model += "(medium)"
					want = `"medium"`
				}
			case "filter":
				rules.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{"reasoning_effort"}}}
				want = ""
			}
			got := captureCompatPersistentRequest(t, req, opts, rules)
			if got.path != "/v1/chat/completions" || got.body.Get("reasoning_effort").Raw != want || got.body.Get("messages.#").Int() != 1 || got.body.Get("input").Exists() {
				t.Fatalf("expected Chat effort %q, got %s %s", want, got.path, got.body.Raw)
			}
		})
	}
}

// Exercise the network boundary, not just the usage parser. One response may
// carry a deadline item early and only token accounting at the terminal.
func TestOpenAICompatPersistentUsageAndContinuations(t *testing.T) {
	for _, transport := range []string{"http", "sse", "compact"} {
		t.Run(transport, func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			var calls atomic.Int32
			const item = `{"type":"reasoning_deadline","reason":"activated","deadline":"2090-02-01T00:00:00Z"}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				n := calls.Add(1)
				body, err := io.ReadAll(req.Body)
				if err != nil || gjson.GetBytes(body, "reasoning.experimental.persistent.deadline").Str != "24h" ||
					gjson.GetBytes(body, "reasoning.effort").Exists() || gjson.GetBytes(body, "tools.0.type").Str != "clock" {
					t.Errorf("outbound mode lost: %s (%v)", body, err)
				}
				if n == 2 && gjson.GetBytes(body, "previous_response_id").Str != "resp_1" {
					t.Error("lost linked response")
				}
				output := ""
				if n == 1 {
					output = item
				}
				if transport == "sse" {
					w.Header().Set("Content-Type", "text/event-stream")
					if n == 1 {
						_, _ = fmt.Fprintf(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"item\":%s}\n\n", item)
					}
					_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"test\"}\n\n")
					output = ""
				} else {
					w.Header().Set("Content-Type", "application/json")
				}
				response := fmt.Sprintf(`{"status":"completed","id":"resp_%d","output":[%s],"model":"fixture","service_tier":"priority","usage":{"input_tokens":16,"output_tokens":4,"total_tokens":20,"input_tokens_details":{"cached_tokens":8}}}`, n, output)
				if transport == "sse" {
					_, _ = fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\n", response)
				} else {
					_, _ = io.WriteString(w, response)
				}
			}))
			defer server.Close()
			e := NewOpenAICompatExecutor("fixture-compat", &config.Config{})
			auth := &coreauth.Auth{ID: t.Name(), Provider: e.Identifier(), ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL + "/v1", "api_key": "fixture-key"}}
			gc, _ := gin.CreateTestContext(httptest.NewRecorder())
			gc.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			gc.Set("apiKey", "downstream-fixture")
			ctx := usage.WithCorrelation(context.WithValue(t.Context(), "gin", gc), usage.CorrelationIDs{SessionID: "same-client-session"})
			for i, extra := range []string{`"input":"start"`, `"previous_response_id":"resp_1","input":[{"type":"function_call_output","call_id":"c","output":"ok"}]`} {
				payload := []byte(`{"model":"fixture",` + extra + "," + compatPersistentSettings + "}")
				request := core.Request{Model: "fixture", Payload: payload}
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: payload, Stream: transport == "sse"}
				if transport == "compact" {
					opts.Alt = "responses/compact"
				}
				if opts.Stream {
					result, err := e.ExecuteStream(ctx, auth, request, opts)
					if err != nil {
						t.Fatal(err)
					}
					for chunk := range result.Chunks {
						if chunk.Err != nil {
							t.Fatal(chunk.Err)
						}
					}
				} else if _, err := e.Execute(ctx, auth, request, opts); err != nil {
					t.Fatal(err)
				}
				r := read()
				want := usage.DeadlineActivated
				if i == 1 {
					want = usage.DeadlineInherited
				}
				if r.Persistent.Client != usage.PersistentResponses || r.Persistent.Outbound != usage.PersistentResponses || !r.Persistent.Clock || !r.Persistent.Sent ||
					r.Execution.OutboundEffort != usage.EffortUnset || r.Execution.ClientEffort != usage.EffortUnset || r.Execution.DeadlineReason != want ||
					r.Execution.Status != usage.StatusCompleted || r.ResponseServiceTier != "priority" || r.Detail.TotalTokens != 20 || r.Detail.CachedTokens != 8 || r.Failed {
					t.Fatalf("turn %d: %+v %+v usage %+v", i, r.Persistent, r.Execution, r.Detail)
				}
			}
			if calls.Load() != 2 {
				t.Fatalf("unexpected extra request: %d", calls.Load())
			}
		})
	}
}
