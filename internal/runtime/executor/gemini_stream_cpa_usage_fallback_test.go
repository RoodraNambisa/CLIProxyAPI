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

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/wsrelay"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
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
	const id = "gemini-usage-relay"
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
			{ID: req.ID, Type: wsrelay.MessageTypeStreamChunk, Payload: map[string]any{"data": `data: {"candidates":[{"content":{"parts":[{"text":"OK"}]}}],"usageMeta`}},
			{ID: req.ID, Type: wsrelay.MessageTypeStreamChunk, Payload: map[string]any{"data": `data":{"promptTokenCount":2,"candidatesTokenCount":1,"totalTokenCount":3}}` + "\n\ndata: " + terminal + "\n\n"}},
		}
		if tail != "" {
			messages = append(messages, wsrelay.Message{ID: req.ID, Type: wsrelay.MessageTypeStreamChunk, Payload: map[string]any{"data": "data: " + tail + "\n\n"}})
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
	result, err := exec.ExecuteStream(t.Context(), &cliproxyauth.Auth{ID: id}, core.Request{Model: "gemini-2.5-flash", Payload: []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)}, streamTerminalOptions(sdktranslator.FormatGemini, true))
	if err != nil {
		t.Fatal(err)
	}
	var frames []gjson.Result
	var markers int
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
		if core.IsSuccessfulStreamTerminalChunk(chunk) {
			markers++
			continue
		}
		frames = append(frames, gjson.ParseBytes(chunk.Payload))
	}
	if errClient := <-clientErr; errClient != nil {
		t.Fatal(errClient)
	}
	if markers != 1 || len(frames) != 3 || frames[0].Get("usageMetadata").Exists() || frames[0].Get("cpaUsageMetadata.totalTokenCount").Int() != 3 || frames[1].Get("candidates.0.finishReason").String() != "STOP" || frames[2].Get("usageMetadata.totalTokenCount").Int() != want {
		t.Fatalf("markers=%d frames=%v", markers, frames)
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
