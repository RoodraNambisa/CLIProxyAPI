package executor

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCodexSessionInstructionsAtTransport(t *testing.T) {
	for _, mode := range []string{"http", "sse", "ws", "ws-stream"} {
		t.Run(mode, func(t *testing.T) {
			ws := strings.HasPrefix(mode, "ws")
			stream := mode == "sse" || mode == "ws-stream"
			wires := make(chan []byte, 3)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !ws {
					body, _ := io.ReadAll(r.Body)
					wires <- body
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "data: "+`{"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}`+"\n\n")
					return
				}
				upgrader := websocket.Upgrader{}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				for i := 1; ; i++ {
					_, body, err := conn.ReadMessage()
					if err != nil {
						return
					}
					wires <- body
					id := "r" + strconv.Itoa(i)
					_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"`+id+`"}}`))
					_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"`+id+`","status":"completed","output":[]}}`))
				}
			}))
			defer server.Close()
			cfg := &config.Config{}
			var exec auth.ProviderExecutor = NewCodexExecutor(cfg)
			if ws {
				web := NewCodexWebsocketsExecutor(cfg)
				defer web.CloseExecutionSession(t.Name())
				exec = web
			}
			cred := &auth.Auth{ID: uuid.NewString(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture", "websockets": "true"}}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream, Headers: http.Header{"Session-Id": {"session"}}, Metadata: map[string]any{core.CallerScopeMetadataKey: "caller", core.ExecutionSessionMetadataKey: t.Name()}}
			call := func(mode, extra string) error {
				body := []byte(`{"model":"gpt-6-astra","client_metadata":{"cpa_session_instructions":"` + mode + `","keep":"value"},` + extra + `"input":[{"role":"user","content":"next"}]}`)
				req := core.Request{Model: "gpt-6-astra", Payload: body}
				if stream {
					res, err := exec.ExecuteStream(t.Context(), cred, req, opts)
					if err != nil {
						return err
					}
					for chunk := range res.Chunks {
						if chunk.Err != nil {
							return chunk.Err
						}
					}
					return nil
				}
				_, err := exec.Execute(t.Context(), cred, req, opts)
				return err
			}
			if err := call("start", `"instructions":"base",`); err != nil {
				t.Fatal(err)
			}
			first := <-wires
			if bytes.Contains(first, []byte("cpa_session_instructions")) || gjson.GetBytes(first, "input.0.content.0.text").Str != "base" || gjson.GetBytes(first, "instructions").Str != "" {
				t.Fatal(string(first))
			}
			extra := `"instructions":"next only",`
			if ws {
				extra += `"previous_response_id":"r1",`
			}
			if err := call("reuse", extra); err != nil {
				t.Fatal(err)
			}
			second := <-wires
			if bytes.Contains(second, []byte("cpa_session_instructions")) || (gjson.GetBytes(second, "input.0.content.0.text").Str == "base") == ws || gjson.GetBytes(second, "instructions").Str != "next only" {
				t.Fatal(string(second))
			}
			if ws && call("reuse", extra) == nil {
				t.Fatal("stale parent accepted")
			}
			opts.Headers.Set("Session-Id", "other")
			if call("reuse", "") == nil || len(wires) != 0 {
				t.Fatal("cross-session request reached provider")
			}
		})
	}
}
