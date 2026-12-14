package executor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func captureCodexRequestUsage(t *testing.T) func() usage.Record {
	t.Helper()
	c := &alphaUsageCollector{authID: t.Name()}
	usage.RegisterPlugin(c)
	t.Cleanup(func() { c.mu.Lock(); c.closed = true; c.records = nil; c.mu.Unlock() })
	return func() usage.Record {
		t.Helper()
		if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
			t.Fatal(err)
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(c.records) != 1 {
			t.Fatalf("got %d records, want exactly one per turn", len(c.records))
		}
		result := c.records[0]
		c.records = nil
		return result
	}
}

func TestCodexUsageRequestWireEvidence(t *testing.T) {
	const updated = `{"reasoning":{"effort":"medium"},"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]}`
	for _, tc := range []struct {
		name, transport, model, body         string
		format                               translator.Format
		protocol                             usage.Transport
		client, update, outbound, wireUpdate usage.Effort
		source                               usage.EffortSource
		transform                            usage.EffortTransform
	}{
		{"chat default", "http", "gpt-5.4", `{"messages":[{"role":"user","content":"fixture"}]}`, translator.FormatOpenAI, usage.TransportSSE, 0, 0, usage.EffortMedium, 0, usage.SourceTopLevel, usage.TransformCompatibility},
		{"chat explicit", "stream", "gpt-5.4", `{"messages":[],"reasoning_effort":"low"}`, translator.FormatOpenAI, usage.TransportSSE, usage.EffortLow, 0, usage.EffortLow, 0, usage.SourceTopLevel, 0},
		{"chat translated", "websocket-stream", "gpt-5.4", `{"messages":[],"reasoning_effort":"high"}`, translator.FormatOpenAI, usage.TransportWebSocket, usage.EffortHigh, 0, usage.EffortHigh, 0, usage.SourceTopLevel, 0},
		{"native", "websocket", "gpt-6.2-astra", updated, translator.FormatOpenAIResponse, usage.TransportWebSocket, usage.EffortMedium, usage.EffortHigh, usage.EffortMedium, usage.EffortHigh, usage.SourceUpdate, 0},
		{"folded", "http", "gpt-5.4", updated, translator.FormatOpenAIResponse, usage.TransportSSE, usage.EffortMedium, usage.EffortHigh, usage.EffortHigh, 0, usage.SourceTopLevel, usage.TransformCompatibility},
		{"suffix", "compact", "gpt-6.2-astra(low)", updated, translator.FormatOpenAIResponse, usage.TransportHTTP, usage.EffortMedium, usage.EffortHigh, usage.EffortLow, 0, usage.SourceTopLevel, usage.TransformSuffix},
		{"fallback", "websocket-http-fallback", "gpt-6.2-astra", updated, translator.FormatOpenAIResponse, usage.TransportSSE, usage.EffortMedium, usage.EffortHigh, usage.EffortMedium, usage.EffortHigh, usage.SourceUpdate, 0},
		{"payload", "websocket-stream", "gpt-6.2-astra", updated, translator.FormatOpenAIResponse, usage.TransportWebSocket, usage.EffortMedium, usage.EffortHigh, usage.EffortMedium, 0, usage.SourceTopLevel, usage.TransformPayload},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			cfg := &config.Config{}
			if tc.name == "payload" {
				cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"reasoning.effort": "medium"}}}
			}
			wire := testCodexRequestControlsWire(t, tc.format, tc.transport, []byte(tc.body), false, cfg, func(_ *coreauth.Auth, req *core.Request, _ *core.Options) { req.Model = tc.model })
			record := read()
			got := record.Execution
			if record.UpstreamTransport != tc.protocol || got.ClientEffort != tc.client || got.ClientUpdate != tc.update || got.OutboundEffort != tc.outbound || got.OutboundUpdate != tc.wireUpdate || got.EffortSource != tc.source || got.Transform != tc.transform {
				t.Fatalf("wire %s, protocol %s, evidence %+v", wire, record.UpstreamTransport, got)
			}
			if gjson.GetBytes(wire, "reasoning.effort").Str != tc.outbound.String() || gjson.GetBytes(wire, "input.0.reasoning.effort").Str != tc.wireUpdate.String() {
				t.Fatalf("observation differs from the wire: %s", wire)
			}
			if tc.transport != "compact" && got.Status != usage.StatusCompleted {
				t.Fatalf("lost upstream terminal: %+v", got)
			}
		})
	}
}

func TestCodexUsageRequestWebsocketContinuation(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			var connections atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				upgrader := websocket.Upgrader{}
				conn, err := upgrader.Upgrade(w, req, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				connections.Add(1)
				for turn := 1; ; turn++ {
					_, body, errRead := conn.ReadMessage()
					if errRead != nil {
						return
					}
					if turn == 1 || turn == 3 {
						reason, stamp := "activated", "2030-01-01T00:00:00Z"
						if turn == 3 {
							reason, stamp = "updated", "2030-01-02T00:00:00Z"
						}
						event := fmt.Sprintf(`{"type":"response.output_item.done","item":{"type":"reasoning_deadline","deadline":%q,"reason":%q}}`, stamp, reason)
						if err = conn.WriteMessage(websocket.TextMessage, []byte(event)); err != nil {
							t.Error(err)
							return
						}
					}
					if turn == 2 && gjson.GetBytes(body, "input.0.reasoning.effort").Exists() {
						t.Error("usage injected an inherited update into the request")
					}
					done := fmt.Sprintf(`{"type":"response.done","response":{"id":"r%d","status":"completed","reasoning":{"effort":"low"},"output":[]}}`, turn)
					if err = conn.WriteMessage(websocket.TextMessage, []byte(done)); err != nil {
						t.Error(err)
						return
					}
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ws := NewCodexWebsocketsExecutor(&config.Config{})
			session := t.Name()
			defer ws.CloseExecutionSession(session)
			auth := &coreauth.Auth{ID: session, Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture", "websockets": "true"}}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.ExecutionSessionMetadataKey: session}}
			const first int64 = 1893456000
			for i, tc := range []struct {
				body     string
				source   usage.EffortSource
				reason   usage.DeadlineReason
				deadline int64
				mode     string
			}{
				{`{"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}],"reasoning":{"effort":"medium"}}`, usage.SourceUpdate, usage.DeadlineActivated, first, "persistent"},
				{`{"input":[],"previous_response_id":"r1"}`, usage.SourcePreviousResponse, usage.DeadlineInherited, first, "persistent"},
				{`{"input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}],"previous_response_id":"r2"}`, usage.SourcePreviousResponse, usage.DeadlineUpdated, first + 86400, "persistent"},
				{`{"input":[],"previous_response_id":"r3"}`, usage.SourcePreviousResponse, usage.DeadlineInherited, first + 86400, "persistent"},
				{`{"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}],"previous_response_id":"r2"}`, usage.SourceUpdate, 0, 0, ""},
				{`{"input":[],"previous_response_id":"r1"}`, usage.SourcePreviousResponse, usage.DeadlineInherited, first, "persistent"},
				{`{"input":[]}`, 0, 0, 0, ""},
				// A fresh activation wins over r5's explicit high update, with or without a baseline.
				{`{"previous_response_id":"r5","input":[],"reasoning":{"effort":"medium","experimental":{"persistent":{"deadline":"24h"}}}}`, usage.SourceTopLevel, 0, 0, "persistent"},
				{`{"previous_response_id":"r5","input":[],"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`, usage.SourceTopLevel, 0, 0, "persistent"},
			} {
				req := core.Request{Model: "gpt-6.3-astra", Payload: []byte(tc.body)}
				if stream {
					result, err := ws.ExecuteStream(ctx, auth, req, opts)
					if err != nil {
						t.Fatalf("turn %d: %v", i+1, err)
					}
					for chunk := range result.Chunks {
						if chunk.Err != nil {
							t.Fatal(chunk.Err)
						}
					}
				} else if _, err := ws.Execute(ctx, auth, req, opts); err != nil {
					t.Fatalf("turn %d: %v", i+1, err)
				}
				record := read()
				e := record.Execution
				if record.UpstreamTransport != usage.TransportWebSocket || record.WorkMode != tc.mode || e.EffortSource != tc.source || e.Status != usage.StatusCompleted || e.ResponseEffort != usage.EffortLow || e.DeadlineAt != tc.deadline || e.DeadlineReason != tc.reason || e.RenewalRequested != (i == 2) {
					t.Fatalf("turn %d: mode=%q evidence=%+v", i+1, record.WorkMode, e)
				}
				if tc.source == usage.SourcePreviousResponse && (e.ClientUpdate != 0 || e.OutboundUpdate != 0) {
					t.Fatal("inherited update leaked into wire evidence")
				}
			}
			if connections.Load() != 1 {
				t.Fatalf("got %d connections", connections.Load())
			}
		})
	}
}

func TestCodexUsageRequestRawHTTPResponse(t *testing.T) {
	for _, mode := range []string{"compact", "sse", "trusted", "disconnect", "failure", "image", "image-stream"} {
		t.Run(mode, func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				_, _ = io.Copy(io.Discard, req.Body)
				if mode == "image" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"status":"completed","reasoning":{"effort":"high"},"data":[{"b64_json":"fixture"}]}`)
					return
				}
				if mode == "compact" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"object":"response.compaction","status":"completed","reasoning":{"effort":"high"},"output":[]}`)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprintln(w, `data: {"type":"response.created","response":{"reasoning":{"effort":"high"}}}`)
				_, _ = fmt.Fprintln(w)
				switch mode {
				case "disconnect":
					return
				case "image-stream":
					_, _ = fmt.Fprintln(w, `data: {"type":"response.completed","response":{"status":"completed","output":[]}}`)
				case "failure":
					_, _ = fmt.Fprintln(w, `data: {"type":"response.failed","response":{"error":{"code":"invalid_request_error","message":"fixture"}}}`)
				default:
					_, _ = fmt.Fprintln(w, `data: {"type":"response.done","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[]}}`)
				}
				_, _ = fmt.Fprintln(w)
			}))
			defer server.Close()
			e := NewCodexExecutor(&config.Config{})
			auth := &coreauth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
			req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"input":"fixture","reasoning":{"effort":"low"}}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.TrustUpstreamSSEMetadataKey: mode == "trusted" || mode == "failure"}}
			if mode == "image" || mode == "image-stream" {
				req = core.Request{Model: "gpt-image-2", Payload: []byte(`{"prompt":"fixture","reasoning":{"effort":"low"}}`)}
				opts.SourceFormat = translator.FromString(codexOpenAIImageSourceFormat)
				opts.Alt = codexOpenAIImageGenerations
			}
			if mode == "compact" {
				opts.Alt = "responses/compact"
			}
			var err error
			wantTransport := usage.TransportSSE
			if mode == "compact" || mode == "image" {
				wantTransport = usage.TransportHTTP
				_, err = e.Execute(t.Context(), auth, req, opts)
			} else {
				var stream *core.StreamResult
				stream, err = e.ExecuteStream(t.Context(), auth, req, opts)
				if err == nil {
					for chunk := range stream.Chunks {
						if chunk.Err != nil {
							err = chunk.Err
						}
					}
				}
			}
			record := read()
			evidence := record.Execution
			wantStatus := usage.StatusCompleted
			switch mode {
			case "sse", "trusted":
				wantStatus = usage.StatusIncomplete
			case "disconnect":
				wantStatus = usage.StatusDisconnected
			case "failure":
				wantStatus = usage.StatusFailed
			}
			wantFailure := mode == "disconnect" || mode == "failure"
			if record.UpstreamTransport != wantTransport || (err != nil) != wantFailure || record.Failed != wantFailure || evidence.Status != wantStatus || evidence.ResponseEffort != usage.EffortHigh || record.ReasoningEffort != "low" || (evidence.IncompleteReason == usage.IncompleteTokens) != (wantStatus == usage.StatusIncomplete) {
				t.Fatalf("err=%v failed=%t effort=%q evidence=%+v", err, record.Failed, record.ReasoningEffort, evidence)
			}
		})
	}
}

func TestCodexUsageRequestPersistentLevels(t *testing.T) {
	const body = `{"reasoning":{"effort":"medium","experimental":{"persistent":{"deadline":"24h"}}},"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]}`
	for _, route := range []string{"http", "websocket", "websocket-stream", "compact", "payload"} {
		t.Run(route, func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			transport, input := route, body
			cfg := &config.Config{}
			level, update, transform := usage.EffortMedium, usage.EffortHigh, usage.TransformUnset
			if route == "payload" {
				transport = "http"
				// Exercise an effort-only edit with no update to remove.
				input = `{"reasoning":{"effort":"medium","experimental":{"persistent":{"deadline":"24h"}}},"input":[]}`
				cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"reasoning.effort": "high"}}}
				level, update, transform = usage.EffortHigh, usage.EffortUnset, usage.TransformPayload
			}
			wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, transport, []byte(input), false, cfg, func(_ *coreauth.Auth, req *core.Request, _ *core.Options) { req.Model = "gpt-6.3-astra" })
			row := read()
			e := row.Execution
			if row.WorkMode != "persistent" || row.ReasoningEffort != "" || e.EffortSource != usage.SourceTopLevel ||
				e.ClientEffort != usage.EffortMedium || e.ClientUpdate != update || e.OutboundEffort != level ||
				e.OutboundUpdate != update || e.Transform != transform || gjson.GetBytes(wire, "reasoning.effort").Str != level.String() ||
				gjson.GetBytes(wire, "input.0.reasoning.effort").Str != update.String() || gjson.GetBytes(wire, "reasoning.experimental.persistent.deadline").Str != "24h" {
				t.Fatalf("mode=%q evidence=%+v wire=%s", row.WorkMode, e, wire)
			}
		})
	}
}

func TestCodexUsageRequestWebsocketFallbackFailure(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			var dial, post atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if websocket.IsWebSocketUpgrade(r) {
					dial.Add(1)
					w.WriteHeader(http.StatusUpgradeRequired)
					return
				}
				post.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("X-Request-Id", "fallback-id")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"status":"failed","model":"fallback-model","reasoning":{"effort":"high"},"error":{"message":"fixture","code":"server_error"}}`)
			}))
			defer server.Close()
			ws := NewCodexWebsocketsExecutor(&config.Config{})
			auth := &coreauth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
			req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"input":[]}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: req.Payload, Stream: stream}
			outcome := &core.RequestUsageOutcome{}
			ctx := core.WithRequestUsageOutcome(core.WithDownstreamWebsocket(t.Context()), outcome)
			var err error
			if stream {
				_, err = ws.ExecuteStream(ctx, auth, req, opts)
			} else {
				_, err = ws.Execute(ctx, auth, req, opts)
			}
			outcome.FinalizeFailure()
			row := read()
			if err == nil || dial.Load() != 1 || post.Load() != 1 || !row.Failed || row.UpstreamTransport != usage.TransportSSE ||
				row.UpstreamStatusCode != 503 || row.UpstreamRequestID != "fallback-id" || row.ResponseModel != "fallback-model" ||
				row.Execution.ResponseEffort != usage.EffortHigh || row.Execution.Status != usage.StatusFailed {
				t.Fatalf("dials=%d posts=%d err=%v transport=%s HTTP=%d id=%q model=%q evidence=%+v", dial.Load(), post.Load(), err, row.UpstreamTransport, row.UpstreamStatusCode, row.UpstreamRequestID, row.ResponseModel, row.Execution)
			}
		})
	}
}

func TestCodexUsageRequestSteerAfterHandshakeRetry(t *testing.T) {
	var dials atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if dials.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var up websocket.Upgrader
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, err = conn.ReadMessage(); err != nil {
			return
		}
		if err = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"r1"}}`)); err != nil {
			return
		}
		if _, _, err = conn.ReadMessage(); err != nil {
			return
		}
		for _, frame := range []string{
			`{"type":"response.steer.accepted","steer":{"id":"s","previous_response_id":"r1"}}`,
			`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`,
			`{"type":"response.created","response":{"id":"r2"}}`,
			`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`,
		} {
			if err = conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
				t.Error(err)
				return
			}
		}
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()
	cfg := &config.Config{NoCooldownStatusCodes: []int{503}, Codex: config.CodexConfig{ResponseSteering: true}}
	m := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
	m.SetConfig(cfg)
	m.SetRetryConfig(1, 0, 0)
	ws := NewCodexWebsocketsExecutor(cfg)
	defer ws.CloseExecutionSession(t.Name())
	m.RegisterExecutor(ws)
	const model = "steer-retry-fixture"
	a := &coreauth.Auth{ID: t.Name(), Provider: "codex", Status: coreauth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "websockets": "true", "api_key": "fixture"}}
	if _, err := m.Register(coreauth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: model}})
	defer registry.GetGlobalRegistry().UnregisterClient(a.ID)
	records := make(chan usage.Record, 4)
	usage.RegisterPlugin(&streamTerminalUsagePlugin{authID: a.ID, records: records})
	turn := &core.WebsocketTurn{Steering: true}
	ctx, cancel := context.WithTimeout(core.WithWebsocketTurn(core.WithDownstreamWebsocket(t.Context()), turn), 5*time.Second)
	defer cancel()
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: true, Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
	res, err := m.ExecuteStream(ctx, []string{"codex"}, core.Request{Model: model, Payload: []byte(`{"input":[]}`)}, opts)
	if err != nil {
		t.Fatal(err)
	}
	sent := false
	for ch := range res.Chunks {
		if ch.Err != nil {
			t.Fatal(ch.Err)
		}
		if !sent && bytes.Contains(ch.Payload, []byte("response.created")) {
			control := []byte(`{"type":"response.steer","previous_response_id":"r1","reasoning":{"effort":"medium","experimental":{"persistent":{"deadline":"24h"}}},"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]}`)
			if err = turn.Submit(control, func(b core.WebsocketBinding, steer bool) error { return m.AuthorizeWebsocketControl(ctx, b, steer) }); err != nil {
				t.Fatal(err)
			}
			sent = true
		}
	}
	if err = usage.DefaultManager().Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	if !sent || dials.Load() != 2 || len(records) != 2 {
		t.Fatalf("sent=%t dials=%d rows=%d", sent, dials.Load(), len(records))
	}
	first, next := <-records, <-records
	e := next.Execution
	if first.Execution.Attempts != 2 || e.Attempts != 1 || e.CredentialSwitches != 0 || !next.UpstreamCommitted ||
		e.ClientEffort != usage.EffortMedium || e.OutboundEffort != usage.EffortMedium || e.OutboundUpdate != usage.EffortHigh ||
		e.EffortSource != usage.SourceTopLevel || next.WorkMode != "persistent" {
		t.Fatalf("opening=%+v successor=%+v mode=%q", first.Execution, e, next.WorkMode)
	}
}
