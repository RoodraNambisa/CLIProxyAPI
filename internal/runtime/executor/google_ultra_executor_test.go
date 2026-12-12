package executor

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestGoogleUltraRoutes(t *testing.T) {
	cfg := &config.Config{GoogleUltra: config.GoogleUltraConfig{ClientID: "client", ClientSecret: "secret", ClientVersion: "fixture/1"}}
	e := NewGoogleUltraExecutor(cfg)
	a := &auth.Auth{Provider: "google-ultra", ID: "fixture", Metadata: map[string]any{"access_token": "test-token"}, Attributes: map[string]string{"header:X-Goog-User-Project": "billing", "header:DPoP": "invalid", "header:X-Goog-Api-Key": "invalid"}}
	calls := 0
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		data, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil || r.URL.String() != "https://generativelanguage.googleapis.com/v1beta/interactions:createPerUserQuota" || r.Header.Get("Authorization") != "Bearer test-token" || r.Header.Get("X-Goog-Api-Key") != "" || r.Header.Get("X-Goog-User-Project") != "" || r.Header.Get("DPoP") != "" || r.Header.Get("Api-Revision") != geminiInteractionsAPIRevision || r.Header.Get("X-Goog-Api-Client") != "fixture/1" {
			t.Fatal("wrong Ultra target or credentials")
		}
		if gjson.GetBytes(data, "model").String() != "gemini-4-neon" || gjson.GetBytes(data, "service_tier").Exists() || gjson.GetBytes(data, "store").Raw != "false" {
			t.Fatalf("bad request %s", data)
		}
		contentType, body := "application/json", `{"id":"i1","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"hello"}]}]}`
		if gjson.GetBytes(data, "stream").Bool() {
			contentType = "text/event-stream"
			body = "data: " + `{"event_type":"interaction.complete","interaction":` + body + "}\n\n"
			if r.Header.Get("Accept") != contentType {
				t.Error("SSE not requested")
			}
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Request: r, Header: http.Header{"Content-Type": {contentType}}}, nil
	}))
	req := core.Request{Model: "gemini-4-neon", Payload: []byte(`{"model":"gemini-4-neon","input":"hi","service_tier":"priority","store":true}`)}
	opts := core.Options{SourceFormat: translator.FormatInteractions}
	if _, err := e.Execute(ctx, a, req, opts); err != nil {
		t.Fatal(err)
	}
	stream, err := e.ExecuteStream(ctx, a, req, opts)
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}
	opts.SourceFormat = translator.FormatOpenAIResponse
	if _, err := e.Execute(ctx, a, req, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := e.CountTokens(ctx, a, req, opts); err == nil {
		t.Fatal("countTokens allowed")
	}
	if _, err := NewGoogleUltraExecutor(nil).Execute(ctx, a, req, opts); err == nil {
		t.Fatal("missing client accepted")
	}
	a.Attributes["api_key"] = "fake"
	if _, err := e.Execute(ctx, a, req, opts); err == nil || calls != 3 {
		t.Fatal("API key sent to plan endpoint")
	}
}

func TestGoogleUltraRefreshPreservesCredential(t *testing.T) {
	_, key, err := googleultra.GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{GoogleUltra: config.GoogleUltraConfig{ClientID: "fixture", ClientSecret: "secret", ClientVersion: "fixture/1"}}
	a := &auth.Auth{Provider: "google-ultra", Metadata: map[string]any{"access_token": "old", "refresh_token": "refresh", "dpop": googleultra.DPoPToMetadataMap(&googleultra.DPoPConfig{JWK: key})}}
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != googleultra.TokenURL || r.Header.Get("DPoP") == "" {
			t.Fatal("missing proof")
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Dpop-Nonce": {"rotated"}}, Body: io.NopCloser(strings.NewReader(`{"access_token":"new","expires_in":3600}`))}, nil
	}))
	updated, err := NewGoogleUltraExecutor(cfg).Refresh(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if a.Metadata["access_token"] != "old" || updated.Metadata["access_token"] != "new" || updated.Metadata["refresh_token"] != "refresh" || googleultra.ExtractDPoPConfig(updated.Metadata).Nonce != "rotated" {
		t.Fatal("refresh mutated original or lost rotation")
	}
}

func TestGoogleUltraNonstreamSSE(t *testing.T) {
	data := []byte("data: " + `{"event_type":"step.delta","delta":{"type":"text","text":"ok"}}` + "\n\ndata: " + `{"event_type":"interaction.complete","interaction":{"id":"test","status":"completed"}}`)
	result, err := googleUltraInteractionResponse(data, http.Header{"Content-Type": {"text/event-stream"}})
	if err != nil || gjson.GetBytes(result, "steps.0.content.0.text").String() != "ok" {
		t.Fatalf("SSE fallback %s %v", result, err)
	}
	if _, err := googleUltraInteractionResponse([]byte(`{"status":"failed"}`), nil); err == nil {
		t.Fatal("accepted failed interaction")
	}
}

func TestGoogleUltraRequiresInteractionTerminal(t *testing.T) {
	const partial = "data: {\"event_type\":\"step.delta\",\"delta\":{\"type\":\"text\",\"text\":\"partial\"}}\n\n"
	const done = "event: done\ndata: [DONE]\n\n"
	const complete = "data: {\"event_type\":\"interaction.complete\",\"interaction\":{\"id\":\"result\",\"status\":\"completed\",\"usage\":{\"total_input_tokens\":5,\"total_output_tokens\":7,\"total_tokens\":12}}}\n\n"
	for _, tc := range []struct {
		name, tail string
		valid      bool
	}{
		{"missing interaction", done, false},
		{"generic finish", "data: {\"event_type\":\"finish\"}\n\n" + done, false},
		{"json done", "data: {\"event_type\":\"done\"}\n\n", false},
		{"failed interaction", strings.Replace(complete, "completed", "failed", 1) + done, false},
		{"short terminal", complete + done, true},
		{"finish before interaction", "data: {\"event_type\":\"finish\"}\n\n" + complete + done, true},
		{"long terminal without done", strings.Replace(complete, "interaction.complete", "interaction.completed", 1), true},
		{"type terminal", strings.Replace(complete, "event_type", "type", 1) + done, true},
	} {
		for _, format := range []translator.Format{translator.FormatInteractions, translator.FormatOpenAIResponse} {
			t.Run(tc.name+"/"+format.String(), func(t *testing.T) {
				cfg := &config.Config{GoogleUltra: config.GoogleUltraConfig{ClientID: "client", ClientSecret: "fixture", ClientVersion: "test/1"}}
				e := NewGoogleUltraExecutor(cfg)
				a := &auth.Auth{Provider: "google-ultra", ID: t.Name(), Metadata: map[string]any{"access_token": "fixture"}}
				records := make(chan usage.Record, 2)
				usage.RegisterPlugin(&streamTerminalUsagePlugin{authID: a.ID, records: records})
				ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
					_ = r.Body.Close()
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(partial + tc.tail)), Request: r}, nil
				}))
				result, err := e.ExecuteStream(ctx, a, core.Request{Model: "gemini-4-neon", Payload: []byte("{\"model\":\"gemini-4-neon\",\"input\":\"sample\"}")}, core.Options{
					SourceFormat: translator.FormatInteractions, ResponseFormat: format, Stream: true, Metadata: map[string]any{core.StreamTerminalMarkerMetadataKey: true},
				})
				if err != nil {
					t.Fatal(err)
				}
				var visible strings.Builder
				markers := 0
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						err = chunk.Err
					}
					if core.IsSuccessfulStreamTerminalChunk(chunk) {
						markers++
					}
					visible.Write(chunk.Payload)
				}
				if tc.valid {
					if err != nil || markers != 1 || format == translator.FormatOpenAIResponse && !strings.Contains(visible.String(), "response.completed") {
						t.Errorf("valid terminal lost: %v, markers %d: %s", err, markers, visible.String())
					}
				} else if err == nil || markers != 0 || strings.Contains(visible.String(), "[DONE]") || strings.Contains(visible.String(), "response.completed") || strings.Contains(visible.String(), "\"event_type\":\"done\"") {
					t.Errorf("truncated stream signalled completion: %v, markers %d", err, markers)
				}
				select {
				case record := <-records:
					if record.Provider != "google-ultra" || record.Failed == tc.valid || tc.valid && record.Detail.TotalTokens != 12 {
						t.Errorf("usage: provider %q, failed %t, total %d", record.Provider, record.Failed, record.Detail.TotalTokens)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("missing usage")
				}
			})
		}
	}
}
