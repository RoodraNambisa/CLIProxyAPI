package executor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/wsrelay"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestGeminiExecutorStreamFilteredUsage(t *testing.T) {
	for _, provider := range []string{"gemini", "vertex", "vertex-service-account"} {
		for _, tc := range []struct {
			format    sdktranslator.Format
			tail, alt string
			want      int64
		}{
			{sdktranslator.FormatGemini, "", "", 94},
			{sdktranslator.FormatGemini, "", "json", 0},
			{sdktranslator.FormatGemini, `{"cpaUsageMetadata":{"promptTokenCount":36,"candidatesTokenCount":2,"totalTokenCount":38}}` + "\n\ndata: " + `{"usageMetadata":{"promptTokenCount":7,"candidatesTokenCount":2,"totalTokenCount":9}}`, "", 9},
			{sdktranslator.FormatInteractions, `{"cpa_usage_metadata":{"total_token_count":38}}` + "\n\ndata: " + `{"usage_metadata":{"prompt_token_count":7,"candidates_token_count":4,"total_token_count":11}}`, "", 11},
			{sdktranslator.FormatClaude, "", "", 58},
			{sdktranslator.FormatInteractions, "", "", 94},
			{sdktranslator.FormatOpenAIResponse, "", "", 94},
			{sdktranslator.FormatOpenAI, "", "", 94},
			{sdktranslator.FormatGemini, `{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15}}`, "", 15},
			{sdktranslator.FormatClaude, `{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15}}`, "", 5},
			{sdktranslator.FormatOpenAIResponse, `{"candidates":[],"usageMetadata":{"promptTokenCount":9,"candidatesTokenCount":3,"totalTokenCount":12}}`, "", 12},
			{sdktranslator.FormatOpenAIResponse, `{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15}}`, "", 15},
		} {
			t.Run(fmt.Sprintf("%s/%s/alt=%s/usage=%d", provider, tc.format, tc.alt, tc.want), func(t *testing.T) {
				body := "data: " + `{"candidates":[{"content":{"parts":[{"text":"OK"}]}}],"usageMetadata":{"promptTokenCount":36,"candidatesTokenCount":2,"totalTokenCount":94,"thoughtsTokenCount":56},"modelVersion":"fixture","responseId":"rid"}` + "\n\n" +
					"data: " + `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":null}` + "\n\n"
				if strings.Contains(tc.tail, `"candidates":[]`) {
					body = strings.Replace(body, `"usageMetadata":{"promptTokenCount":36,"candidatesTokenCount":2,"totalTokenCount":94,"thoughtsTokenCount":56},`, "", 1)
				}
				if tc.tail != "" {
					body += "data: " + tc.tail + "\n\n"
				}
				ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.URL.Host == "oauth-fixture.invalid" {
						return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"access_token":"fixture","token_type":"Bearer","expires_in":3600}`))}, nil
					}
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
				}))
				exec, auth := newGoogleMultiAgentFixtureExecutor(t, provider, &config.Config{})
				req := core.Request{Model: "gemini-2.5-flash", Payload: []byte(`{"contents":[],"input":[],"messages":[]}`)}
				opts := core.Options{SourceFormat: tc.format, Alt: tc.alt, Stream: true, Metadata: map[string]any{core.StreamTerminalMarkerMetadataKey: true}}
				result, err := exec.ExecuteStream(ctx, auth, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				var got []int64
				var filtered bool
				markers := 0
				for chunk := range result.Chunks {
					if core.IsSuccessfulStreamTerminalChunk(chunk) {
						markers++
						continue
					}
					if chunk.Err != nil {
						t.Fatal(chunk.Err)
					}
					for _, line := range bytes.Split(chunk.Payload, []byte("\n")) {
						data := helps.JSONPayload(line)
						if gjson.GetBytes(data, "cpaUsageMetadata.totalTokenCount").Int() == 94 {
							filtered = true
						}
						for _, key := range []string{"usageMetadata.totalTokenCount", "usage.output_tokens", "interaction.usage.total_tokens", "usage.total_tokens", "response.usage.total_tokens"} {
							if v := gjson.GetBytes(data, key); v.Exists() {
								got = append(got, v.Int())
							}
						}
					}
				}
				if markers != 1 {
					t.Fatalf("got %d terminal markers, want one", markers)
				}
				if tc.format == sdktranslator.FormatGemini && !filtered {
					t.Fatal("intermediate usage was not filtered")
				}
				if tc.want == 0 && len(got) > 0 || tc.want != 0 && (len(got) != 1 || got[0] != tc.want) {
					t.Fatalf("usage %v, want %d once", got, tc.want)
				}
			})
		}
	}
}

func TestAIStudioFilteredUsageAcrossRelayBoundaries(t *testing.T) {
	t.Run("fallback on clean EOF", func(t *testing.T) {
		checkAIStudioRelayUsage(t, `{"candidates":[{"finishReason":"STOP"}]}`, "", 3)
	})
	t.Run("terminal provisional counters before real usage", func(t *testing.T) {
		checkAIStudioRelayUsage(t, `{"candidates":[{"finishReason":"STOP"}],"cpaUsageMetadata":{"totalTokenCount":5}}`, `{"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":6,"totalTokenCount":8}}`, 8)
	})
}

func checkAIStudioRelayUsage(t *testing.T, terminal, tail string, want int64) {
	t.Helper()
	chunks := []string{
		`data: {"candidates":[{"content":{"parts":[{"text":"OK"}]}}],"usageMeta`,
		`data":{"promptTokenCount":2,"candidatesTokenCount":1,"totalTokenCount":3}}` + "\n\ndata: " + terminal + "\n\n",
	}
	if tail != "" {
		chunks = append(chunks, "data: "+tail+"\n\n")
	}
	req := core.Request{Model: "gemini-2.5-flash", Payload: []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)}
	payloads, markers, errs := runAIStudioRelayStream(t, req, streamTerminalOptions(sdktranslator.FormatGemini, true), chunks)
	var frames []gjson.Result
	for _, payload := range payloads {
		frames = append(frames, gjson.ParseBytes(payload))
	}
	if len(errs) != 0 || markers != 1 || len(frames) != 3 || frames[0].Get("usageMetadata").Exists() || frames[0].Get("cpaUsageMetadata.totalTokenCount").Int() != 3 || frames[1].Get("candidates.0.finishReason").String() != "STOP" || frames[2].Get("usageMetadata.totalTokenCount").Int() != want {
		t.Fatalf("errors=%v markers=%d frames=%v", errs, markers, frames)
	}
}

func runAIStudioRelayStream(t *testing.T, request core.Request, opts core.Options, chunks []string) ([][]byte, int, []error) {
	t.Helper()
	id := strings.ToLower(t.Name())
	connected := make(chan struct{})
	relay := wsrelay.NewManager(wsrelay.Options{ProviderFactory: func(*http.Request) (string, error) { return id, nil }, OnConnected: func(string) { close(connected) }})
	server := httptest.NewServer(relay.Handler())
	defer server.Close()
	defer relay.Stop(context.Background())
	conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+relay.Path(), nil)
	if errDial != nil {
		t.Fatal(errDial)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Log(errClose)
		}
	}()
	select {
	case <-connected:
	case <-t.Context().Done():
		t.Fatal("relay connection cancelled")
	}
	clientErr := make(chan error, 1)
	go func() {
		var req wsrelay.Message
		if err := conn.ReadJSON(&req); err != nil {
			clientErr <- err
			return
		}
		messages := []wsrelay.Message{
			{ID: req.ID, Type: wsrelay.MessageTypeStreamStart, Payload: map[string]any{"status": http.StatusOK}},
		}
		for _, chunk := range chunks {
			messages = append(messages, wsrelay.Message{ID: req.ID, Type: wsrelay.MessageTypeStreamChunk, Payload: map[string]any{"data": chunk}})
		}
		messages = append(messages, wsrelay.Message{ID: req.ID, Type: wsrelay.MessageTypeStreamEnd})
		for _, message := range messages {
			if err := conn.WriteJSON(message); err != nil {
				clientErr <- err
				return
			}
		}
		clientErr <- nil
	}()
	exec := NewAIStudioExecutor(&config.Config{}, id, relay)
	result, err := exec.ExecuteStream(t.Context(), &cliproxyauth.Auth{ID: id}, request, opts)
	if err != nil {
		t.Fatal(err)
	}
	payloads, markers, errs := collectStreamTerminalChunks(t, result)
	if errClient := <-clientErr; errClient != nil {
		t.Fatal(errClient)
	}
	return payloads, markers, errs
}

func runGeminiUsageStream(t *testing.T, provider string, req core.Request, opts core.Options, frames ...string) ([]byte, int, []error, usage.Record) {
	t.Helper()
	id := strings.ToLower(t.Name())
	records := make(chan usage.Record, 1)
	usage.RegisterPlugin(&streamTerminalUsagePlugin{authID: id, records: records})
	var chunks []string
	for _, frame := range frames {
		chunks = append(chunks, "data: "+frame+"\n\n")
	}
	var payloads [][]byte
	var markers int
	var errs []error
	if provider == "aistudio" {
		payloads, markers, errs = runAIStudioRelayStream(t, req, opts, chunks)
	} else {
		exec, auth := newGoogleMultiAgentFixtureExecutor(t, provider, &config.Config{})
		auth.ID = id
		ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			_ = r.Body.Close()
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(strings.Join(chunks, "")))}, nil
		}))
		result, err := exec.ExecuteStream(ctx, auth, req, opts)
		if err != nil {
			t.Fatal(err)
		}
		payloads, markers, errs = collectStreamTerminalChunks(t, result)
	}
	select {
	case record := <-records:
		return bytes.Join(payloads, []byte("\n")), markers, errs, record
	case <-time.After(5 * time.Second):
		t.Fatal("no stream usage record")
		return nil, 0, nil, usage.Record{}
	}
}

func TestGeminiMultiImageStreamUsageTail(t *testing.T) {
	const first = `{"candidates":[{"index":0,"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"YWJj"}}]},"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":4}}`
	const second = `{"candidates":[{"index":1,"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"ZGVm"}}]},"finishReason":"STOP"}]}`
	const tail = `{"usageMetadata":{"totalTokenCount":9}}`
	const model = "gemini-nano-banana-3"
	for _, tc := range []struct {
		provider string
		format   sdktranslator.Format
		request  string
	}{
		{"aistudio", sdktranslator.FormatGemini, `{"contents":[{"role":"user","parts":[{"text":"draw"}]}],"generationConfig":{"candidateCount":2}}`},
		{"aistudio", sdktranslator.FormatOpenAI, `{"messages":[{"role":"user","content":"draw"}],"n":2}`},
		{"aistudio", sdktranslator.FormatOpenAIResponse, `{"input":"draw","tools":[{"type":"image_generation","n":2}]}`},
		{"gemini", sdktranslator.FormatOpenAIResponse, `{"input":"draw","tools":[{"type":"image_generation","n":2}]}`},
		{"vertex", sdktranslator.FormatOpenAIResponse, `{"input":"draw","tools":[{"type":"image_generation","n":2}]}`},
	} {
		t.Run(tc.provider+"/"+tc.format.String(), func(t *testing.T) {
			req := core.Request{Model: model, Payload: []byte(tc.request)}
			opts := streamTerminalOptions(tc.format, true)
			t.Run("usage after last candidate", func(t *testing.T) {
				data, markers, errs, record := runGeminiUsageStream(t, tc.provider, req, opts, first, first, second, tail)
				if len(errs) != 0 || markers != 1 || record.Failed || record.Detail.TotalTokens != 9 || !bytes.Contains(data, []byte("ZGVm")) {
					t.Fatalf("second image=%t total=%d failed=%t markers=%d errors=%v", bytes.Contains(data, []byte("ZGVm")), record.Detail.TotalTokens, record.Failed, markers, errs)
				}
				if tc.format == sdktranslator.FormatOpenAIResponse {
					var totals []int64
					for _, line := range bytes.Split(data, []byte("\n")) {
						event := gjson.ParseBytes(helps.JSONPayload(line))
						if event.Get("type").Str == "response.completed" {
							totals = append(totals, event.Get("response.usage.total_tokens").Int())
						}
					}
					if len(totals) != 1 || totals[0] != 9 || bytes.Count(data, []byte("event: response.output_item.done")) != 2 {
						t.Fatalf("completion totals=%v, want [9] and two image items", totals)
					}
				}
			})
			t.Run("missing second candidate", func(t *testing.T) {
				data, markers, errs, record := runGeminiUsageStream(t, tc.provider, req, opts, first, first)
				if len(errs) != 1 || markers != 0 || !record.Failed || bytes.Contains(data, []byte("response.completed")) {
					t.Fatalf("incomplete stream reported success: failed=%t markers=%d errors=%v", record.Failed, markers, errs)
				}
			})
			if tc.format == sdktranslator.FormatOpenAIResponse {
				t.Run("clean EOF without final usage", func(t *testing.T) {
					data, markers, errs, record := runGeminiUsageStream(t, tc.provider, req, opts, first, second)
					if len(errs) != 0 || markers != 1 || record.Failed || record.Detail.TotalTokens != 4 ||
						bytes.Count(data, []byte("event: response.completed")) != 1 || !bytes.Contains(data, []byte(`"total_tokens":4`)) {
						t.Fatalf("lost EOF fallback: total=%d markers=%d errors=%v", record.Detail.TotalTokens, markers, errs)
					}
				})
			}
		})
	}
}

func TestGeminiPartialTerminalUsagePreservesThoughts(t *testing.T) {
	for _, provider := range []string{"gemini", "vertex", "aistudio", "gemini-interactions"} {
		t.Run(provider, func(t *testing.T) {
			first := `{"candidates":[{"content":{"parts":[{"text":"ok"}]}}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":3,"thoughtsTokenCount":5,"totalTokenCount":10}}`
			last := `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":4}}`
			req := core.Request{Model: "gemini-2.5-flash", Payload: []byte(`{"input":"hi"}`)}
			opts := streamTerminalOptions(sdktranslator.FormatOpenAIResponse, true)
			if provider == "gemini-interactions" {
				first = `{"event_type":"step.delta","delta":{"type":"text","text":"ok"},"usage":{"total_input_tokens":2,"total_output_tokens":3,"total_thought_tokens":5,"total_tokens":10}}`
				last = `{"event_type":"interaction.completed","interaction":{"status":"completed","usage":{"total_input_tokens":2,"total_output_tokens":4}}}`
				opts.SourceFormat = sdktranslator.FormatInteractions
				opts.ResponseFormat = sdktranslator.FormatOpenAIResponse
				t.Run("native frames unchanged", func(t *testing.T) {
					native := streamTerminalOptions(sdktranslator.FormatInteractions, true)
					data, markers, errs, record := runGeminiUsageStream(t, provider, req, native, first, last)
					if len(errs) != 0 || markers != 1 || record.Failed || record.Detail.TotalTokens != 11 || !bytes.Contains(data, []byte("data: "+last+"\n\n")) {
						t.Fatalf("native terminal changed or usage lost: %s", data)
					}
				})
			}
			data, markers, errs, record := runGeminiUsageStream(t, provider, req, opts, first, last)
			d := record.Detail
			if len(errs) != 0 || markers != 1 || record.Failed || d.InputTokens != 2 || d.OutputTokens != 9 || d.ReasoningTokens != 5 || d.TotalTokens != 11 {
				t.Errorf("input=%d output=%d thoughts=%d total=%d markers=%d errors=%v", d.InputTokens, d.OutputTokens, d.ReasoningTokens, d.TotalTokens, markers, errs)
			}
			var completed gjson.Result
			for _, line := range bytes.Split(data, []byte("\n")) {
				if node := gjson.GetBytes(helps.JSONPayload(line), "response.usage"); node.Exists() {
					completed = node
				}
			}
			if completed.Get("output_tokens").Int() != 9 || completed.Get("output_tokens_details.reasoning_tokens").Int() != 5 || completed.Get("total_tokens").Int() != 11 {
				t.Errorf("partial count reached client: %s", completed.Raw)
			}
		})
	}
}

func TestGeminiProvisionalUsageDoesNotHideStreamFailure(t *testing.T) {
	body := "data: " + `{"candidates":[{"finishReason":"STOP"}],"cpaUsageMetadata":{"totalTokenCount":5}}` + "\n\n" +
		"data: " + `{"error":{"message":"upstream failed"}}` + "\n\n"
	for _, provider := range []string{"gemini", "vertex"} {
		t.Run(provider, func(t *testing.T) {
			ctx := streamTerminalContext(streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				_ = r.Body.Close()
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
			}))
			exec, auth := newGoogleMultiAgentFixtureExecutor(t, provider, &config.Config{})
			req := core.Request{Model: "gemini-2.5-flash", Payload: []byte(`{"contents":[]}`)}
			result, err := exec.ExecuteStream(ctx, auth, req, streamTerminalOptions(sdktranslator.FormatGemini, true))
			if err != nil {
				t.Fatal(err)
			}
			payloads, markers, errs := collectStreamTerminalChunks(t, result)
			if markers != 0 || len(errs) != 1 {
				t.Fatalf("unexpected terminal state: markers=%d, errors=%v", markers, errs)
			}
			for _, payload := range payloads {
				if gjson.GetBytes(payload, "usageMetadata").Exists() {
					t.Fatal("failed stream emitted fallback usage")
				}
			}
		})
	}
}
