package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

const videoClientBody = `{"model":"gpt-6.3-astra","tools":[{"type":"video_read","execution":"client"}],"input":[{"role":"user","content":[{"type":"input_text","text":"What's in clip?"},{"type":"input_video_reference","execution":"client","video_id":"clip"}]}]}`

type videoResponseTransport struct {
	captured []byte
	native   bool
	count    int
}

func videoResponseEvents(native bool) []string {
	item := `{"type":"function_call","name":"cpa_video_metadata","call_id":"cv1","id":"fc_a","arguments":"{\"video_id\":\"clip\"}","status":"completed"}`
	if native {
		item = `{"type":"video_metadata_call","execution":"client","id":"vmc_cv1","call_id":"cv1","video_id":"clip","status":"completed"}`
	}
	var events []string
	if !native {
		events = append(events,
			`{"type":"response.output_item.added","output_index":0,"item":{"id":"fc_a","type":"function_call","name":"cpa_video_metadata","call_id":"cv1","arguments":"","status":"in_progress"}}`,
			`{"type":"response.function_call_arguments.delta","item_id":"fc_a","output_index":0,"delta":"{\"video_id\":\"clip\"}"}`,
			`{"type":"response.function_call_arguments.done","item_id":"fc_a","output_index":0,"arguments":"{\"video_id\":\"clip\"}"}`)
	}
	return append(events, `{"type":"response.output_item.done","output_index":0,"item":`+item+`}`,
		`{"type":"response.completed","response":{"object":"response","id":"resp_cv","model":"gpt-6.3-astra","status":"completed","output":[`+item+`],"usage":{"input_tokens":16,"output_tokens":26,"total_tokens":42}}}`)
}

func (t *videoResponseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.count++
	if !strings.HasSuffix(req.URL.Path, "/responses") {
		return nil, errors.New("incorrect video endpoint")
	}
	var err error
	t.captured, err = io.ReadAll(req.Body)
	if err = errors.Join(err, req.Body.Close()); err != nil {
		return nil, err
	}
	var b strings.Builder
	for _, event := range videoResponseEvents(t.native) {
		fmt.Fprintf(&b, "event: %s\ndata: %s\n\n", gjson.Get(event, "type").Str, event)
	}
	return &http.Response{Request: req, StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(b.String()))}, nil
}

func exerciseClientVideo(t *testing.T, e coreVideoExecutor, ctx context.Context, a *auth.Auth, stream bool, payload string) string {
	t.Helper()
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: []byte(payload), Stream: stream, Metadata: map[string]any{core.TrustUpstreamSSEMetadataKey: true}}
	req := core.Request{Model: "gpt-6.3-astra", Payload: []byte(payload)}
	if !stream {
		result, err := e.Execute(ctx, a, req, opts)
		if err != nil {
			t.Fatal(err)
		}
		return string(result.Payload)
	}
	result, err := e.ExecuteStream(ctx, a, req, opts)
	if err != nil {
		t.Fatal(err)
	}
	var got strings.Builder
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
		got.Write(chunk.Payload)
	}
	return got.String()
}

type coreVideoExecutor interface {
	Execute(context.Context, *auth.Auth, core.Request, core.Options) (core.Response, error)
	ExecuteStream(context.Context, *auth.Auth, core.Request, core.Options) (*core.StreamResult, error)
}

func checkClientVideoResponse(t *testing.T, raw string) {
	t.Helper()
	if strings.Contains(raw, "cpa_video_") || strings.Contains(raw, "function_call_arguments") ||
		!strings.Contains(raw, `"type":"video_metadata_call"`) || !strings.Contains(raw, `"video_id":"clip"`) || !strings.Contains(raw, `"total_tokens":42`) {
		t.Fatalf("incomplete or unconverted response: %.650s", raw)
	}
}

func TestCodexClientVideoRoundTrip(t *testing.T) {
	for _, native := range []bool{false, true} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("native=%t/stream=%t", native, stream), func(t *testing.T) {
				transport := &videoResponseTransport{native: native}
				ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", transport)
				a := &auth.Auth{ID: "test", Provider: "codex", Attributes: map[string]string{"auth_kind": "oauth"}, Metadata: map[string]any{"account_id": "acct", "access_token": "test"}}
				if native {
					a.Attributes = map[string]string{"auth_kind": "api_key", "api_key": "test", "base_url": "https://api.example.invalid/v1"}
					a.Metadata = nil
				}
				got := exerciseClientVideo(t, NewCodexExecutor(&config.Config{}), ctx, a, stream, videoClientBody)
				upstream := string(transport.captured)
				if transport.count != 1 || strings.Contains(upstream, "input_video_reference") != native || strings.Contains(upstream, "cpa_video_metadata") == native {
					t.Fatalf("unexpected requests=%d payload=%.300s", transport.count, upstream)
				}
				checkClientVideoResponse(t, got)
				if stream && !native {
					// Trust mode writes the executor's bytes without downstream repair.
					for _, kind := range []string{"response.output_item.added", "response.output_item.done", "response.completed"} {
						frame, tail, ok := strings.Cut(got, "\n\n")
						data, okData := strings.CutPrefix(frame, "event: "+kind+"\ndata: ")
						if !ok || !okData || !gjson.Valid(data) || gjson.Get(data, "type").Str != kind {
							t.Fatalf("invalid bridged SSE frame for %s: %.300s", kind, frame)
						}
						got = tail
					}
					if strings.TrimSpace(got) != "" {
						t.Fatalf("unexpected trailing frame: %.300s", got)
					}
				}
			})
		}
	}
}

func clientVideoFailure(t *testing.T, ctx context.Context, exec coreVideoExecutor, a *auth.Auth, payload string, opts core.Options) error {
	t.Helper()
	req := core.Request{Model: "gpt-6.3-astra", Payload: []byte(payload)}
	opts.SourceFormat = translator.FormatOpenAIResponse
	if !opts.Stream {
		_, err := exec.Execute(ctx, a, req, opts)
		return err
	}
	result, err := exec.ExecuteStream(ctx, a, req, opts)
	if err == nil {
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				err = chunk.Err
			}
		}
	}
	return err
}

func checkVideoFailure(t *testing.T, err error, status int, wantBody, message string) {
	t.Helper()
	var failure interface {
		StatusCode() int
		ResponseBody() []byte
		Headers() http.Header
	}
	if !errors.As(err, &failure) || failure.StatusCode() != status ||
		string(failure.ResponseBody()) != wantBody || gjson.Get(err.Error(), "error.message").Str != message ||
		gjson.Get(err.Error(), "error.param").Str != "input[2]" {
		t.Fatalf("unexpected public or matching error: %v, want %d %s", err, status, wantBody)
	}
	if status == 429 && failure.Headers().Get("Retry-After") != "12" {
		t.Fatalf("lost retry hint: %v", failure.Headers())
	}
}

func TestCodexClientVideoErrorPaths(t *testing.T) {
	const diagnostic = "cpa_video_read /private/clip.mp4"
	const failure = `{"error":{"type":"invalid_request_error","code":"invalid_tool","message":"` + diagnostic + `","param":"input[2]"},"trace":9007199254740993}`
	const failed = `{"type":"response.failed","sequence_number":9,"response":` + failure + `}`
	const overload = `{"type":"response.failed","response":{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"` + diagnostic + `","param":"input[2]"}}}`
	const capacity = `{"error":{"message":"Selected model is at capacity. ` + diagnostic + `","param":"input[2]"}}`
	const safe = "Authorization required for private models. See https://docs.example.invalid/usage"
	for _, tc := range []struct {
		name, input, body, message string
		status, want               int
		bootstrap, native          bool
	}{
		{"http", videoClientBody, failure, "Video request failed.", 400, 400, false, false},
		{"terminal", videoClientBody, failed, "Video request failed.", 200, 400, false, false},
		{"bootstrap", videoClientBody, overload, "Video request failed.", 200, 429, true, false},
		{"capacity-http", videoClientBody, capacity, "Video request failed.", 400, 429, false, false},
		{"capacity-sse", videoClientBody, `{"type":"response.failed","response":` + capacity + `}`, "Video request failed.", 200, 429, false, false},
		{"safe", videoClientBody, strings.Replace(failure, diagnostic, safe, 1), safe, 400, 400, false, false},
		{"ordinary", `{"input":"hello"}`, failure, diagnostic, 400, 400, false, false},
		{"native", videoClientBody, failure, diagnostic, 400, 400, false, true},
	} {
		for _, stream := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/stream=%t", tc.name, stream), func(t *testing.T) {
				ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					_ = r.Body.Close()
					raw, mime := tc.body, "application/json"
					if tc.status == 200 {
						raw, mime = "data: "+raw+"\n\n", "text/event-stream"
					}
					return &http.Response{Request: r, StatusCode: tc.status, Header: http.Header{"Content-Type": {mime}, "Retry-After": {"12"}}, Body: io.NopCloser(strings.NewReader(raw))}, nil
				}))
				a := &auth.Auth{ID: "test", Provider: "codex", Metadata: map[string]any{"account_id": "acct", "access_token": "test"}}
				if tc.native {
					a.Attributes = map[string]string{"api_key": "fixture", "base_url": "https://example.invalid/v1"}
					a.Metadata = nil
				}
				cfg := &config.Config{Codex: config.CodexConfig{StreamBootstrapBuffering: tc.bootstrap}}
				err := clientVideoFailure(t, ctx, NewCodexExecutor(cfg), a, tc.input, core.Options{Stream: stream})
				want := strings.Replace(tc.body, "Selected model is at capacity. "+diagnostic, tc.message, 1)
				checkVideoFailure(t, err, tc.want, strings.Replace(want, diagnostic, tc.message, 1), tc.message)
			})
		}
	}
}

func TestCodexVideoRejectsUnroutableFile(t *testing.T) {
	for _, input := range []string{compatNativeVideo, strings.ReplaceAll(compatNativeVideo, "file-remote", "file-cpav-local")} {
		transport := new(videoResponseTransport)
		ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", transport)
		a := &auth.Auth{ID: "oauth", Provider: "codex", Metadata: map[string]any{"access_token": "test", "account_id": "acct"}}
		_, err := NewCodexExecutor(&config.Config{}).Execute(ctx, a, core.Request{Model: "gpt-6.3-astra", Payload: []byte(input)}, core.Options{SourceFormat: translator.FormatOpenAIResponse})
		if !errors.Is(err, codexvideo.ErrUnsupported) || transport.count != 0 {
			t.Fatalf("err=%v network=%d", err, transport.count)
		}
	}
}

func TestCodexClientVideoWebsocketErrors(t *testing.T) {
	const diagnostic = "data:image/png;base64,YQ=="
	const failure = `{"error":{"type":"invalid_request_error","code":"invalid_tool","message":"` + diagnostic + `","param":"input[2]"}}`
	for _, event := range []string{
		`{"type":"error","status":400,"body":` + failure + `}`,
		`{"type":"response.failed","response":` + failure + `}`,
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", gjson.Get(event, "type").Str, stream), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					u := websocket.Upgrader{}
					conn, err := u.Upgrade(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer func() { _ = conn.Close() }()
					if _, _, err = conn.ReadMessage(); err == nil {
						if err = conn.WriteMessage(websocket.TextMessage, []byte(event)); err != nil {
							t.Error(err)
						}
						_, _, _ = conn.ReadMessage()
					}
				}))
				defer server.Close()
				conn, _, err := (&websocket.Dialer{}).Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = conn.Close() }()
				// Require this preconnected loopback socket. A mismatched session must fail without dialing.
				ctx := core.WithRequiredUpstreamWebsocket(t.Context())
				enforce := false
				e := NewCodexWebsocketsExecutor(&config.Config{Codex: config.CodexConfig{EnforceSoftwareIdentity: &enforce}})
				e.store = &codexWebsocketSessionStore{}
				a := &auth.Auth{ID: "fixture", Provider: "codex", Metadata: map[string]any{"access_token": "test", "account_id": "acct", "codex_fingerprint_mode": "off"}}
				sess := e.getOrCreateSession("fixture")
				defer e.CloseExecutionSession("fixture")
				sess.conn, sess.authID, sess.authInstanceID = conn, a.ID, a.RuntimeInstanceID()
				sess.wsURL, err = buildCodexResponsesWebsocketURL(config.DefaultCodexBaseURL + "/responses")
				if err != nil {
					t.Fatal(err)
				}
				policy := helps.ResolveCodexIdentityPolicy(e.compiledIdentityPolicies(), a)
				headers, err := prepareCodexWebsocketHeadersForURL(ctx, nil, a, "test", e.cfg, nil, policy)
				if err != nil {
					t.Fatal(err)
				}
				applyCodexRouteHint(headers, a, []byte(videoClientBody))
				sess.identityPolicyDigest = helps.CodexIdentityConnectionDigest(helps.WithCodexIdentityConnection(ctx, policy, headers))
				opts := core.Options{Stream: stream, Metadata: map[string]any{core.ExecutionSessionMetadataKey: "fixture"}}
				err = clientVideoFailure(t, ctx, e, a, videoClientBody, opts)
				checkVideoFailure(t, err, 400, strings.Replace(event, diagnostic, "Video request failed.", 1), "Video request failed.")
			})
		}
	}
}

func TestCodexVideoNativeWebsocket(t *testing.T) {
	for _, stream := range []bool{true, false} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			received := make(chan []byte, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				u := websocket.Upgrader{}
				conn, err := u.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				_, body, err := conn.ReadMessage()
				if err != nil {
					t.Error(err)
					return
				}
				received <- body
				for _, event := range videoResponseEvents(true) {
					if err = conn.WriteMessage(websocket.TextMessage, []byte(event)); err != nil {
						t.Error(err)
						return
					}
				}
			}))
			defer server.Close()
			a := &auth.Auth{ID: "key", Provider: "codex", Attributes: map[string]string{"api_key": "test", "base_url": server.URL}}
			got := exerciseClientVideo(t, NewCodexWebsocketsExecutor(&config.Config{}), t.Context(), a, stream, videoClientBody)
			checkClientVideoResponse(t, got)
			if payload := <-received; !strings.Contains(string(payload), "input_video_reference") {
				t.Fatalf("missing upstream reference: %.256s", payload)
			}
		})
	}
}
