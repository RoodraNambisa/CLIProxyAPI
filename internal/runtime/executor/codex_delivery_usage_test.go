package executor

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	tr "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCodexBufferedUsageEvidence(t *testing.T) {
	const created = `{"type":"response.created","response":{"model":"early-model","service_tier":"priority","reasoning":{"effort":"high","experimental":{"persistent":{"deadline":"24h"}}},"id":"r0","status":"in_progress"}}`
	for _, mode := range []string{"sse", "ws", "image"} {
		for _, buffer := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%t", mode, buffer), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if mode == "ws" {
						var up websocket.Upgrader
						c, e := up.Upgrade(w, r, nil)
						if e != nil {
							return
						}
						defer c.Close()
						if _, _, e = c.ReadMessage(); e != nil {
							return
						}
						for _, msg := range []string{created, codexTestBootstrapFailure} {
							if e = c.WriteMessage(websocket.TextMessage, []byte(msg)); e != nil {
								return
							}
						}
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprintf(w, "data: %s\n\ndata: %s\n\n", created, codexTestBootstrapFailure)
				}))
				defer server.Close()
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				cfg := &config.Config{Codex: config.CodexConfig{StreamBootstrapBuffering: buffer}}
				var exec auth.ProviderExecutor = NewCodexExecutor(cfg)
				a := &auth.Auth{ID: t.Name(), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
				read := captureCodexRequestUsage(t)
				req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"input":[]}`)}
				opts := core.Options{SourceFormat: tr.FormatOpenAIResponse, Stream: true}
				if mode == "ws" {
					exec = NewCodexWebsocketsExecutor(cfg)
					ctx = core.WithDownstreamWebsocket(ctx)
				}
				if mode == "image" {
					req.Model = "gpt-image-2"
					req.Payload = []byte(`{"prompt":"fixture"}`)
					opts.SourceFormat = tr.FromString(codexOpenAIImageSourceFormat)
					opts.Alt = codexOpenAIImageGenerations
				}
				stream, err := exec.ExecuteStream(ctx, a, req, opts)
				if stream != nil {
					for ch := range stream.Chunks {
						if ch.Err != nil {
							err = ch.Err
						}
					}
				}

				row := read()
				if err == nil || !row.Failed {
					t.Fatal("expected a rejected request")
				}
				if row.ResponseModel != "early-model" || row.ResponseServiceTier != "priority" || row.Execution.ResponseEffort != usage.EffortHigh || !row.Execution.ResponsePersistent || row.Execution.Status != usage.StatusFailed {
					t.Errorf("lost early evidence: tier=%q execution=%+v", row.ResponseServiceTier, row.Execution)
				}
			})
		}
	}
}

func TestCodexUpgradeFailureEvidence(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Request-Id", "upgrade-rejected")
				w.WriteHeader(503)
				_, _ = io.WriteString(w, `{"error":{"code":"busy","message":"synthetic busy"},"status":"failed","model":"handshake-model","reasoning":{"effort":"low"}}`)
			}))
			defer server.Close()
			a := &auth.Auth{ID: t.Name(), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
			read := captureCodexRequestUsage(t)
			ctx, cancel := context.WithTimeout(core.WithDownstreamWebsocket(t.Context()), 4*time.Second)
			defer cancel()
			ws := NewCodexWebsocketsExecutor(&config.Config{})
			req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"input":[]}`)}
			opts := core.Options{SourceFormat: tr.FormatOpenAIResponse, Stream: stream}
			var err error
			if stream {
				_, err = ws.ExecuteStream(ctx, a, req, opts)
			} else {
				_, err = ws.Execute(ctx, a, req, opts)
			}
			row := read()
			if err == nil || !row.Failed {
				t.Fatal("expected a rejected request")
			}
			if row.UpstreamStatusCode != 503 || row.UpstreamRequestID != "upgrade-rejected" || row.ResponseModel != "handshake-model" || row.Execution.Status != usage.StatusFailed || row.Execution.ResponseEffort != usage.EffortLow {
				t.Errorf("lost HTTP/JSON rejection evidence on %s", row.UpstreamTransport)
			}
		})
	}
}

func TestCodexCancelledWhileSendingUsage(t *testing.T) {
	for _, mode := range []string{"sse", "trusted", "ws", "image"} {
		t.Run(mode, func(t *testing.T) {
			const delta = `{"type":"response.output_text.delta","delta":"fixture","output_index":0,"content_index":0}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "ws" {
					var upgrader websocket.Upgrader
					c, e := upgrader.Upgrade(w, r, nil)
					if e != nil {
						return
					}
					defer c.Close()
					if _, _, e = c.ReadMessage(); e != nil {
						return
					}
					for range 128 {
						if e = c.WriteMessage(websocket.TextMessage, []byte(delta)); e != nil {
							return
						}
					}
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				for range 128 {
					_, _ = fmt.Fprintf(w, "data: %s\n\n", delta)
				}
			}))
			defer server.Close()
			a := &auth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL, "websockets": "true"}}
			read := captureCodexRequestUsage(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"input":[]}`)}
			opts := core.Options{Stream: true, SourceFormat: tr.FormatOpenAIResponse, Metadata: map[string]any{core.TrustUpstreamSSEMetadataKey: mode == "trusted"}}
			if mode == "image" {
				req.Model = "gpt-image-2"
				req.Payload = []byte(`{"prompt":"fixture"}`)
				opts.SourceFormat = tr.FromString(codexOpenAIImageSourceFormat)
				opts.Alt = codexOpenAIImageGenerations
			}
			var exec auth.ProviderExecutor = NewCodexExecutor(&config.Config{})
			if mode == "ws" {
				exec = NewCodexWebsocketsExecutor(&config.Config{})
				ctx = core.WithDownstreamWebsocket(ctx)
			}
			outcome := &core.RequestUsageOutcome{}
			ctx, attempt := core.WithRequestUsageAttempt(core.WithRequestUsageOutcome(ctx, outcome))
			stream, err := exec.ExecuteStream(ctx, a, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			outcome.AcceptStreamAttempt(attempt)
			for len(stream.Chunks) != cap(stream.Chunks) {
				select {
				case <-ctx.Done():
					t.Fatal("buffer did not fill")
				case <-time.After(time.Millisecond):
				}
			}
			// Stop the producer while the downstream buffer is full.
			cancel()
			for range stream.Chunks {
			}
			if row := read(); !row.Failed || row.Detail.TotalTokens != 0 || row.Execution.Status == usage.StatusCancelled {
				t.Fatal("downstream cancellation is not an upstream cancellation event")
			}
		})
	}
}
