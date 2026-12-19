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

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

const compatNativeVideo = `{"model":"alias","tools":[{"type":"video_read","execution":"server"}],"tool_choice":{"type":"video_read"},"input":[{"role":"user","content":[{"type":"input_text","text":"inspect"},{"type":"input_video_reference","execution":"server","file_id":"file-remote"}]}]}`

const compatClientVideo = `{"model":"alias","tools":[{"type":"video_read","execution":"client"}],"input":[
	{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"v1"}]},
	{"type":"video_metadata_call","execution":"client","video_id":"v1","call_id":"meta"},
	{"type":"video_metadata_call_output","execution":"client","call_id":"meta","output":{"width":640,"height":480}},
	{"type":"video_read_call","execution":"client","video_id":"v1","call_id":"read","start_seconds":0,"end_seconds":1,"modalities":["frames"],"frames":{"fps":1}},
	{"type":"video_read_call_output","execution":"client","call_id":"read","output":{"frames":[{"timestamp_seconds":0,"image_url":"data:image/png;base64,YQ=="}]}}
]}`

func executeCompatVideo(ctx context.Context, cfg *config.Config, input string, opts core.Options) (string, error) {
	auth := &coreauth.Auth{Attributes: map[string]string{"base_url": "https://fixture.invalid/v1", "api_key": "fixture"}}
	e := NewOpenAICompatExecutor("fixture", cfg)
	req := core.Request{Model: "resolved", Payload: []byte(input)}
	if !opts.Stream {
		resp, err := e.Execute(ctx, auth, req, opts)
		return string(resp.Payload), err
	}
	stream, err := e.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			err = chunk.Err
		}
		out.Write(chunk.Payload)
	}
	return out.String(), err
}

func TestOpenAICompatVideoForwarding(t *testing.T) {
	const call = `{"type":"video_read_call","execution":"client","video_id":"v1","call_id":"next"}`
	const response = `{"id":"resp_next","object":"response","status":"completed","output":[` + call + `]}`
	const events = "event: response.output_item.done\ndata: " + `{"type":"response.output_item.done","item":` + call + "}\n\n" +
		"event: response.completed\ndata: " + `{"type":"response.completed","response":` + response + "}\n\n"
	for _, tc := range []struct{ name, input string }{
		{"server", compatNativeVideo},
		{"client", compatClientVideo},
		{"parent", `{"previous_response_id":"resp_prev","input":[{"type":"video_read_call_output","execution":"client","call_id":"r","output":"ok"}]}`},
		{"history", `{"input":[{"type":"video_metadata_call","execution":"client","call_id":"m"},{"type":"video_metadata_call_output","call_id":"m","output":"ok"}]}`},
		{"escaped", `{"tools":[{"type":"video\u005fread","execution":"server"}],"input":"start"}`},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", tc.name, stream), func(t *testing.T) {
				want, mime := response, "application/json"
				if stream {
					want, mime = events, "text/event-stream"
				}
				calls := 0
				ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					calls++
					body, err := io.ReadAll(r.Body)
					_ = r.Body.Close()
					got := gjson.ParseBytes(body)
					if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/responses" || r.Header.Get("Authorization") != "Bearer fixture" ||
						got.Get("model").Str != "resolved" || got.Get("stream").Bool() != stream || got.Get("messages").Exists() || got.Get("stream_options").Exists() ||
						!got.Get("metadata.policy").Bool() {
						t.Errorf("bad video request %s %s: %s (%v)", r.Method, r.URL.Path, body, err)
					}
					for _, field := range []string{"tools", "tool_choice", "input", "previous_response_id"} {
						if got.Get(field).Raw != gjson.Get(tc.input, field).Raw {
							t.Errorf("changed video request field %s: %s", field, got.Get(field).Raw)
						}
					}
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {mime}}, Body: io.NopCloser(strings.NewReader(want))}, nil
				}))
				cfg := &config.Config{Payload: config.PayloadConfig{Override: []config.PayloadRule{{
					Models: []config.PayloadModelRule{{Name: "*", Protocol: "openai-response"}},
					Params: map[string]any{"metadata.policy": true},
				}}}}
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream, OriginalRequest: []byte(`{"model":"alias","input":"stale"}`)}
				out, err := executeCompatVideo(ctx, cfg, tc.input, opts)
				if err != nil || calls != 1 || out != want {
					t.Fatalf("calls=%d, err=%v, response=%q", calls, err, out)
				}
			})
		}
	}
}

func TestOpenAICompatVideoRejectsBeforeDispatch(t *testing.T) {
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		_ = r.Body.Close()
		t.Errorf("unexpected dispatch to %s", r.URL.Path)
		return nil, errors.New("unexpected upstream request")
	}))
	for _, tc := range []struct{ name, input, filter string }{
		{"staged", strings.Replace(compatNativeVideo, "file-remote", "file-cpav-fixture", 1), ""},
		{"mixed", strings.Replace(compatNativeVideo, "server", "client", 1), ""},
		{"invalid", `{"input":[{"role":"user","content":[{"type":"video_url","video_url":"fixture"}]}]}`, ""},
		{"input-video", `{"input":[{"role":"user","content":[{"type":"input_video"}]}]}`, ""},
		{"compact", compatClientVideo, ""},
		{"trigger", `{"tools":[{"type":"video_read","execution":"server"}],"input":[{"type":"compaction_trigger"}]}`, ""},
		{"chat", compatNativeVideo, ""},
		{"tool", compatNativeVideo, "tools"},
		{"reference", compatNativeVideo, "input.0.content.1.file_id"},
		{"output", compatClientVideo, "input.4.output.frames"},
		{"stream", compatNativeVideo, "stream"},
	} {
		for _, stream := range []bool{false, true} {
			if tc.name == "stream" && !stream {
				continue
			}
			t.Run(fmt.Sprintf("%s/stream=%t", tc.name, stream), func(t *testing.T) {
				cfg := &config.Config{}
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream}
				if tc.name == "compact" {
					opts.Alt = "responses/compact"
				}
				if tc.name == "chat" {
					opts.SourceFormat = translator.FormatOpenAI
				}
				if tc.filter != "" {
					cfg.Payload.Filter = []config.PayloadFilterRule{{
						Models: []config.PayloadModelRule{{Name: "*", Protocol: "openai-response"}}, Params: []string{tc.filter},
					}}
				}
				out, err := executeCompatVideo(ctx, cfg, tc.input, opts)
				var fault interface {
					StatusCode() int
					SkipAuthResult() bool
				}
				if out != "" || !errors.As(err, &fault) || fault.StatusCode() < 400 || fault.StatusCode() >= 500 || !fault.SkipAuthResult() {
					t.Fatalf("expected a local request error, got %v and %q", err, out)
				}
			})
		}
	}
}

func TestOpenAICompatVideoOrdinaryRequests(t *testing.T) {
	e := NewOpenAICompatExecutor("fixture", &config.Config{})
	for _, input := range []string{
		`{"input":"What is video_read?"}`,
		`{"input":"hi","tools":[{"type":"function","name":"video_read","parameters":{"type":"object"}}],"tool_choice":{"type":"function","name":"video_read"}}`,
		`{"input":[{"type":"function_call","name":"video_read","call_id":"c","arguments":"{\"type\":\"video_read\"}"},{"type":"function_call_output","call_id":"c","output":"video_read"}]}`,
	} {
		req := core.Request{Model: "fixture", Payload: []byte(input)}
		opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: []byte(compatNativeVideo)}
		target, _, body, err := e.preparePayload(t.Context(), nil, req, opts, req.Model, opts.OriginalRequest, false)
		if err != nil || target.endpoint != "/chat/completions" || !strings.Contains(string(body), "video_read") || string(req.Payload) != input {
			t.Fatalf("ordinary request changed: path=%s err=%v body=%s", target.endpoint, err, body)
		}
	}
}

func TestOpenAICompatVideoUpstreamErrors(t *testing.T) {
	const failure = `{"error":{"type":"invalid_request_error","message":"unsupported video input"}}`
	for _, tc := range []struct {
		status, want int
		skip         bool
	}{
		{400, 400, true}, {404, 404, true}, {422, 422, true},
		{200, 400, true}, {401, 401, false}, {429, 429, false}, {302, 502, true},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/stream=%t", tc.status, stream), func(t *testing.T) {
				calls := 0
				ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					calls++
					_ = r.Body.Close()
					if r.URL.Path != "/v1/responses" {
						t.Errorf("unexpected fallback to %s", r.URL.Path)
					}
					body, mime := failure, "application/json"
					if stream && tc.status == http.StatusOK {
						body = "event: response.failed\ndata: " + `{"type":"response.failed","response":` + failure + "}\n\n"
						mime = "text/event-stream"
					}
					header := http.Header{"Content-Type": {mime}}
					if tc.status == http.StatusFound {
						header.Set("Location", "/other")
					}
					return &http.Response{StatusCode: tc.status, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
				}))
				out, err := executeCompatVideo(ctx, &config.Config{}, compatNativeVideo, core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream})
				var fault interface {
					StatusCode() int
					SkipAuthResult() bool
				}
				if calls != 1 || out != "" || !errors.As(err, &fault) || fault.StatusCode() != tc.want || fault.SkipAuthResult() != tc.skip {
					t.Fatalf("attempts=%d error=%v response=%q", calls, err, out)
				}
			})
		}
	}
}

func TestOpenAICompatVideoManagerRouting(t *testing.T) {
	for _, tc := range []struct{ name, input string }{
		{"server", compatNativeVideo}, {"client", compatClientVideo},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", tc.name, stream), func(t *testing.T) {
				req := core.Request{Model: "bound-compat", Payload: []byte(tc.input)}
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream, OriginalRequest: req.Payload}
				got := captureCompatPersistentRequest(t, req, opts, config.PayloadConfig{})
				if got.path != "/v1/responses" || got.body.Get("model").Str != "private-compat" || got.body.Get("input").Raw != gjson.Get(tc.input, "input").Raw || got.body.Get("tools").Raw != gjson.Get(tc.input, "tools").Raw {
					t.Fatalf("unexpected video dispatch: %s %s", got.path, got.body.Raw)
				}
			})
		}
	}
}

func TestOpenAICompatVideoManagerNoCooldown(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		attempts int32
	}{
		{"filtered", 422, 0},
		{"unsupported", 404, 1},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", tc.name, stream), func(t *testing.T) {
				var calls atomic.Int32
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					calls.Add(1)
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `{"error":{"message":"Responses unavailable"}}`)
				}))
				t.Cleanup(upstream.Close)
				rules := config.PayloadConfig{}
				if tc.name == "filtered" {
					rules.Filter = []config.PayloadFilterRule{{
						Models: []config.PayloadModelRule{{Name: "*", Protocol: "openai-response"}}, Params: []string{"input.4.output"},
					}}
				}
				m := compatCapabilityManager(t, upstream.URL+"/v1", rules, nil)
				m.SetRetryConfig(2, 0, 0)
				providers := []string{"capability-compat"}
				req := core.Request{Model: "bound-compat", Payload: []byte(compatClientVideo)}
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream}
				var err error
				if stream {
					_, err = m.ExecuteStream(t.Context(), providers, req, opts)
				} else {
					_, err = m.Execute(t.Context(), providers, req, opts)
				}
				var status core.StatusError
				if !errors.As(err, &status) || status.StatusCode() != tc.status || calls.Load() != tc.attempts || m.SnapshotRequestErrorRetryPolicy()(err) {
					t.Fatalf("attempts=%d err=%v", calls.Load(), err)
				}
				a, ok := m.GetByID(t.Name())
				if !ok || a.Unavailable || a.LastError != nil || !a.NextRetryAfter.IsZero() || a.Quota.Exceeded || len(a.ModelStates) != 0 {
					t.Fatal("video request error affected credential health")
				}
			})
		}
	}
}

func TestOpenAICompatVideoRejectsChatResults(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				_ = r.Body.Close()
				body, mime := `{"choices":[{"message":{"content":"wrong protocol"}}]}`, "application/json"
				if stream {
					body, mime = "data: "+body+"\n\ndata: [DONE]\n\n", "text/event-stream"
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {mime}}, Body: io.NopCloser(strings.NewReader(body))}, nil
			}))
			out, err := executeCompatVideo(ctx, &config.Config{}, compatNativeVideo, core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream})
			if err == nil || out != "" {
				t.Fatalf("unexpected Chat result %q, error %v", out, err)
			}
		})
	}
}
