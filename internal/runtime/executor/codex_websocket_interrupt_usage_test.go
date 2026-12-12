package executor

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCodexWebsocketInterruptUsage(t *testing.T) {
	for _, name := range []string{"normal", "blocked", "upstream-error"} {
		t.Run(name, func(t *testing.T) {
			blocked, failed := name == "blocked", name == "upstream-error"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var upgrader websocket.Upgrader
				peer, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = peer.Close() }()
				if _, _, err = peer.ReadMessage(); err != nil {
					return
				}
				send := func(frame string) {
					if errWrite := peer.WriteMessage(websocket.TextMessage, []byte(frame)); errWrite != nil {
						t.Error(errWrite)
					}
				}
				send(`{"type":"response.created","response":{"id":"r1"}}`)
				if _, _, err = peer.ReadMessage(); err != nil {
					return
				}
				if blocked {
					for range core.StreamBufferSize {
						send(`{"type":"response.output_text.delta","delta":"ok"}`)
					}
				}
				cause := "null"
				if failed {
					cause = `{"code":"rate_limit_exceeded","message":"fixture"}`
				}
				send(`{"type":"response.cancelled","response":{"id":"r1","status":"cancelled","error":` + cause + `,"usage":{"input_tokens":6,"output_tokens":1,"total_tokens":7}}}`)
				_, _, _ = peer.ReadMessage()
			}))
			defer server.Close()
			records := make(chan usage.Record, 4)
			usage.RegisterPlugin(&streamTerminalUsagePlugin{authID: t.Name(), records: records})
			turn := &core.WebsocketTurn{Steering: true}
			ctx, cancel := context.WithTimeout(core.WithWebsocketTurn(core.WithDownstreamWebsocket(t.Context()), turn), 4*time.Second)
			exec := NewCodexWebsocketsExecutor(&config.Config{Codex: config.CodexConfig{ResponseSteering: true}})
			defer exec.CloseExecutionSession(t.Name())
			defer cancel()
			credential := &auth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
			req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":"fixture"}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
			stream, err := exec.ExecuteStream(ctx, credential, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			for chunk := range stream.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
				if bytes.Contains(chunk.Payload, []byte("response.created")) {
					break
				}
			}
			if err = turn.Submit([]byte(`{"type":"response.interrupt","response_id":"r1"}`), func(core.WebsocketBinding, bool) error { return nil }); err != nil {
				t.Fatal(err)
			}

			// The terminal must settle even when the consumer cannot drain its queue.
			select {
			case record := <-records:
				if record.Detail.InputTokens != 6 || record.Detail.OutputTokens != 1 || record.Detail.TotalTokens != 7 || record.Failed != failed {
					t.Fatalf("tokens=%+v failed=%t", record.Detail, record.Failed)
				}
			case <-ctx.Done():
				t.Fatal("missing terminal usage")
			}
			if blocked {
				if len(stream.Chunks) != cap(stream.Chunks) {
					t.Fatal("expected a full downstream queue")
				}
				cancel()
			}
			var gotError bool
			for chunk := range stream.Chunks {
				gotError = gotError || chunk.Err != nil
			}
			if gotError != failed {
				t.Fatalf("unexpected terminal error state %t", gotError)
			}
			if err = usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(records) != 0 {
				t.Fatal("duplicate terminal usage")
			}
		})
	}
}
