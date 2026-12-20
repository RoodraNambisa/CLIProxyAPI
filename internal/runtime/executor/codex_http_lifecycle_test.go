package executor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// The synthetic transport makes reads after a terminal event and ownership
// of the response body observable without a network connection.
type codexHTTPTestBody struct {
	reader io.Reader
	reads  int
	closes int
}

func (b *codexHTTPTestBody) Read(data []byte) (int, error) {
	b.reads++
	return b.reader.Read(data)
}

func (b *codexHTTPTestBody) Close() error {
	b.closes++
	return nil
}

func (b *codexHTTPTestBody) context(t *testing.T, status int, compact bool) context.Context {
	t.Helper()
	return streamTerminalContext(streamTerminalRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		payload, err := io.ReadAll(req.Body)
		if errClose := req.Body.Close(); errClose != nil {
			t.Errorf("close request body: %v", errClose)
		}
		if err != nil {
			return nil, err
		}
		path, accept := "/responses", "text/event-stream"
		if compact {
			path, accept = "/responses/compact", "application/json"
			if gjson.GetBytes(payload, "stream").Exists() {
				t.Error("compact request carried a stream flag")
			}
		}
		if req.URL.Path != path || req.Header.Get("Accept") != accept {
			t.Errorf("upstream request = %s (%s), want %s (%s)", req.URL.Path, req.Header.Get("Accept"), path, accept)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {accept}}, Body: b}, nil
	}))
}

func codexHTTPTestAuth(t *testing.T) *coreauth.Auth {
	t.Helper()
	return &coreauth.Auth{ID: t.Name(), Provider: "codex", Attributes: map[string]string{"base_url": "https://codex.test", "api_key": "fixture"}}
}

func TestCodexHTTPStreamTerminalOwnership(t *testing.T) {
	const done = "event: response.done\r\n" + `data: {"type":"response.done","response":{"id":"r","status":"completed","output":[],"usage":{"input_tokens":5,"output_tokens":7,"total_tokens":12},"tool_usage":{"image_gen":{"input_tokens":1,"output_tokens":2,"total_tokens":3}}}}` + "\r\n\r\n"
	for _, mode := range []struct {
		name         string
		trust, image bool
	}{
		{"translated", false, false},
		{"image", false, true},
		{"trusted", true, false},
		{"trusted with image", true, true},
	} {
		for _, read := range []struct {
			name string
			err  error
		}{{"complete", nil}, {"error with terminal bytes", io.ErrUnexpectedEOF}} {
			t.Run(mode.name+"/"+read.name, func(t *testing.T) {
				body := &codexHTTPTestBody{reader: strings.NewReader(done)}
				if read.err != nil {
					body.reader = &streamTerminalErrorBody{reader: strings.NewReader(done), err: read.err, errWithData: true}
				}
				collector := &alphaUsageCollector{authID: t.Name()}
				usage.RegisterPlugin(collector)
				t.Cleanup(func() {
					collector.mu.Lock()
					collector.closed = true
					collector.records = nil
					collector.mu.Unlock()
				})
				req := core.Request{Model: "gpt-5.4-mini", Payload: []byte(`{"input":"draw","stream":true,"tools":[{"type":"image_generation","model":"gpt-image-1.5"}]}`)}
				ctrl := core.NewRequestBodyReleaseController(int64(len(req.Payload)), nil)
				state := &core.ImageGenerationStreamPassthroughState{}
				opts := streamTerminalOptions(translator.FormatOpenAIResponse, true)
				opts.Metadata[core.BodyReleaseControllerMetadataKey] = ctrl
				opts.Metadata[core.TrustUpstreamSSEMetadataKey] = mode.trust
				opts.Metadata[core.ImageGenerationStreamPassthroughMetadataKey] = mode.image
				opts.Metadata[core.ImageGenerationStreamPassthroughStateMetadataKey] = state
				result, err := NewCodexExecutor(&config.Config{}).ExecuteStream(body.context(t, 200, false), codexHTTPTestAuth(t), req, opts)
				if err != nil {
					t.Fatal(err)
				}
				payloads, markers, failures := collectStreamTerminalChunks(t, result)
				if body.reads != 1 || body.closes != 1 || !ctrl.Released() || state.Enabled() != mode.image {
					t.Fatalf("reads=%d closes=%d released=%t image=%t", body.reads, body.closes, ctrl.Released(), state.Enabled())
				}
				if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
					t.Fatal(err)
				}
				collector.mu.Lock()
				defer collector.mu.Unlock()
				records := collector.records
				if read.err != nil {
					if markers != 0 || len(failures) != 1 || !errors.Is(failures[0], read.err) {
						t.Fatalf("terminal markers=%d failures=%v", markers, failures)
					}
					if len(records) != 1 || !records[0].Failed || records[0].Auxiliary {
						t.Fatal("read error must publish only the failed primary request")
					}
					return
				}
				if markers != 1 || len(failures) != 0 {
					t.Fatalf("terminal markers=%d failures=%v", markers, failures)
				}
				output := bytes.Join(payloads, nil)
				if mode.trust && string(output) != done || !mode.trust && !bytes.Contains(output, []byte(`"type":"response.completed"`)) {
					t.Fatalf("unexpected terminal bytes %q", output)
				}
				if len(records) != 2 || records[0].Failed || records[0].Detail.TotalTokens != 12 || !records[1].Auxiliary || records[1].Model != "gpt-image-1.5" || records[1].Detail.TotalTokens != 3 {
					t.Fatal("expected one primary and one image usage record with the original tool model after release")
				}
			})
		}
	}
}

func TestCodexHTTPRejectionRetainsReplayableRequest(t *testing.T) {
	const failure = `{"error":{"code":"rate_limit_exceeded","message":"retry"}}`
	for _, tc := range []struct {
		name                       string
		stream, compact, bootstrap bool
	}{
		{"buffered", false, false, false},
		{"compact", false, true, false},
		{"stream", true, false, false},
		{"bootstrap", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readUsage := captureCodexRequestUsage(t)
			cfg := &config.Config{}
			status := http.StatusTooManyRequests
			body := &codexHTTPTestBody{reader: &streamTerminalErrorBody{reader: strings.NewReader(failure), err: io.ErrUnexpectedEOF, errWithData: true}}
			if tc.bootstrap {
				cfg.Codex.StreamBootstrapBuffering = true
				status = http.StatusOK
				body.reader = strings.NewReader("data: " + codexTestBootstrapCreated + "\n\ndata: " + codexTestBootstrapFailure + "\n\n")
			}
			req := core.Request{Model: "gpt-5.4-mini", Payload: []byte(`{"input":"hello","stream":true}`)}
			ctrl := core.NewRequestBodyReleaseController(int64(len(req.Payload)), nil)
			ctx := core.WithRequestBodyReleaseController(body.context(t, status, tc.compact), ctrl)
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: tc.stream}
			if tc.compact {
				opts.Alt = "responses/compact"
			}
			exec := NewCodexExecutor(cfg)
			var err error
			if tc.stream {
				var result *core.StreamResult
				result, err = exec.ExecuteStream(ctx, codexHTTPTestAuth(t), req, opts)
				if result != nil {
					t.Fatal("rejection committed a stream")
				}
			} else {
				_, err = exec.Execute(ctx, codexHTTPTestAuth(t), req, opts)
			}
			if tc.stream && !tc.bootstrap {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("stream error = %v, want transport read error", err)
				}
			} else {
				var responseErr core.StatusError
				want := http.StatusTooManyRequests
				if tc.bootstrap {
					want = http.StatusServiceUnavailable
				}
				if !errors.As(err, &responseErr) || responseErr.StatusCode() != want {
					t.Fatalf("error = %v, want status %d", err, want)
				}
			}
			if body.closes != 1 || ctrl.Released() || !ctrl.Replayable() {
				t.Fatalf("closes=%d released=%t replayable=%t", body.closes, ctrl.Released(), ctrl.Replayable())
			}
			if record := readUsage(); !record.Failed {
				t.Fatal("rejection published a successful request")
			}
		})
	}
}

func TestCodexHTTPBufferedAndCompactOwnership(t *testing.T) {
	const jsonResponse = `{"id":"compact","object":"response.compaction","usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}`
	const sseResponse = "data: " + codexTestBootstrapCompleted + "\n\ndata: " + codexTestBootstrapFailure + "\n\n"
	for _, tc := range []struct {
		name, alt, response, id string
		tokens                  int64
		transport               usage.Transport
	}{
		{"buffered", "", sseResponse, "done", 2, usage.TransportSSE},
		{"compact", "responses/compact", jsonResponse, "compact", 5, usage.TransportHTTP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readUsage := captureCodexRequestUsage(t)
			compact := tc.alt != ""
			body := &codexHTTPTestBody{reader: strings.NewReader(tc.response)}
			req := core.Request{Model: "gpt-5.4-mini", Payload: []byte(`{"input":"hello","stream":true}`)}
			ctrl := core.NewRequestBodyReleaseController(int64(len(req.Payload)), nil)
			ctx := core.WithRequestBodyReleaseController(body.context(t, http.StatusOK, compact), ctrl)
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Alt: tc.alt}
			resp, err := NewCodexExecutor(&config.Config{}).Execute(ctx, codexHTTPTestAuth(t), req, opts)
			if err != nil {
				t.Fatal(err)
			}
			if got := gjson.GetBytes(resp.Payload, "id").String(); got != tc.id {
				t.Fatalf("response id = %q, want %q", got, tc.id)
			}
			if body.reads != 2 || body.closes != 1 || ctrl.Replayable() != compact {
				t.Fatalf("reads=%d closes=%d replayable=%t", body.reads, body.closes, ctrl.Replayable())
			}
			record := readUsage()
			if record.Failed || record.Detail.TotalTokens != tc.tokens || record.UpstreamTransport != tc.transport {
				t.Fatalf("failed=%t tokens=%d transport=%v", record.Failed, record.Detail.TotalTokens, record.UpstreamTransport)
			}
		})
	}
}

func TestCodexHTTPBootstrapReplayTrustedEOF(t *testing.T) {
	// The last frame spans multiple data fields and has no trailing separator.
	const prefix = "data: " + codexTestBootstrapCreated + "\r\n\r\n"
	const terminal = "event: response.done\r\n" + `data: {"type":"response.done",` + "\r\n" + `data: "response":{"status":"completed","output":[],"usage":{"input_tokens":2,"total_tokens":2}}}`
	body := &codexHTTPTestBody{reader: strings.NewReader(prefix + terminal)}
	cfg := &config.Config{}
	cfg.Codex.StreamBootstrapBuffering = true
	req := core.Request{Model: "gpt-5.4-mini", Payload: []byte(`{"input":"hello","stream":true}`)}
	ctrl := core.NewRequestBodyReleaseController(int64(len(req.Payload)), nil)
	ctx := core.WithRequestBodyReleaseController(body.context(t, http.StatusOK, false), ctrl)
	opts := streamTerminalOptions(translator.FormatOpenAIResponse, true)
	opts.Metadata[core.TrustUpstreamSSEMetadataKey] = true
	readUsage := captureCodexRequestUsage(t)
	result, err := NewCodexExecutor(cfg).ExecuteStream(ctx, codexHTTPTestAuth(t), req, opts)
	if err != nil {
		t.Fatal(err)
	}
	payloads, markers, failures := collectStreamTerminalChunks(t, result)
	if len(payloads) != 2 || string(payloads[0]) != prefix || string(payloads[1]) != terminal || markers != 1 || len(failures) != 0 {
		t.Fatalf("frames=%q markers=%d failures=%v", payloads, markers, failures)
	}
	if body.closes != 1 || !ctrl.Released() {
		t.Fatalf("closes=%d released=%t", body.closes, ctrl.Released())
	}
	if record := readUsage(); record.Failed || record.Detail.TotalTokens != 2 {
		t.Fatalf("failed=%t tokens=%d", record.Failed, record.Detail.TotalTokens)
	}
}

func TestCodexHTTPManagedStateRejectionClosesUnsentBody(t *testing.T) {
	ctx := helps.WithCodexStateDiagnostic(t.Context(), "managed", "", nil)
	payload := []byte(`{"model":"gpt-5.4-mini","input":"hello"}`)
	body := &codexHTTPTestBody{reader: bytes.NewReader(payload)}
	upstream, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://codex.test/responses", body)
	if err != nil {
		t.Fatal(err)
	}
	req := core.Request{Model: "gpt-5.4-mini", Payload: payload}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse}
	exec := NewCodexExecutor(&config.Config{})
	_, err = exec.applyCodexHTTPSessionIdentity(ctx, codexHTTPTestAuth(t), req, opts, upstream, payload, nil)
	if err == nil || !strings.Contains(err.Error(), "no valid managed State") {
		t.Fatalf("expected a managed state rejection, got %v", err)
	}
	if upstream.Body != body || body.reads != 0 || body.closes != 1 {
		t.Fatalf("unsent body replaced=%t reads=%d closes=%d", upstream.Body != body, body.reads, body.closes)
	}
}
