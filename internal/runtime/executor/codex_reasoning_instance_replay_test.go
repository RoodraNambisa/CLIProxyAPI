package executor

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCodexReasoningReplayDoesNotCrossReuploadedCredentialInstance(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, transport := range []string{"http", "ws-http", "http-ws"} {
			t.Run(fmt.Sprintf("stream=%t/%s", stream, transport), func(t *testing.T) {
				var calls atomic.Int32
				signature := make([]byte, 73)
				signature[0] = 0x80
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var body []byte
					var errRead error
					var conn *websocket.Conn
					if websocket.IsWebSocketUpgrade(r) {
						upgrader := websocket.Upgrader{}
						conn, errRead = upgrader.Upgrade(w, r, nil)
						if errRead != nil {
							t.Error(errRead)
							return
						}
						defer conn.Close()
						_, body, errRead = conn.ReadMessage()
					} else {
						body, errRead = io.ReadAll(r.Body)
					}
					if errRead != nil {
						t.Error(errRead)
					}
					call := calls.Add(1)
					if gjson.GetBytes(body, `input.#(type=="reasoning")`).Exists() != (call == 3) {
						t.Errorf("call %d crossed a service or credential boundary, or lost reload continuity", call)
					}
					result := fmt.Sprintf("{\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"reasoning\",\"encrypted_content\":%q},{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"answer\"}]}}", base64.RawURLEncoding.EncodeToString(signature))
					if conn != nil {
						if err := conn.WriteMessage(websocket.TextMessage, []byte(result)); err != nil {
							t.Error(err)
						}
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprintf(w, "data: %s\n\n", result)
				}))
				defer upstream.Close()
				manager := coreauth.NewManager(nil, nil, nil)
				source := &coreauth.Auth{ID: uuid.NewString(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": upstream.URL}}
				credential, errRegister := manager.Register(t.Context(), source.Clone())
				if errRegister != nil {
					t.Fatal(errRegister)
				}
				if credential.RuntimeInstanceID() == "" {
					t.Fatal("manager did not create an instance")
				}
				var owner, peer SessionRuntime
				defer owner.Close()
				defer peer.Close()
				// Give two hosts the exact same credential snapshot and caller.
				// A reload of owner still sees its history, a peer never does.
				for index, runtime := range []*SessionRuntime{&owner, &peer, &owner, &owner} {
					call := index + 1
					clients := runtime.Codex(&config.Config{})
					var executor coreauth.ProviderExecutor = clients.httpExec
					useWS := transport == "ws-http" && call == 1 || transport == "http-ws" && (call == 2 || call == 3)
					if useWS {
						executor = clients.wsExec
					}
					payload := []byte(`{"messages":[{"role":"user","content":"question"}]}`)
					if call > 1 {
						payload = []byte(`{"messages":[{"role":"user","content":"question"},{"role":"assistant","content":"answer"},{"role":"user","content":"followup"}]}`)
					}
					if call == 4 {
						previous := credential
						if errDelete := manager.Delete(t.Context(), source.ID); errDelete != nil {
							t.Fatal(errDelete)
						}
						credential, errRegister = manager.Register(t.Context(), source.Clone())
						if errRegister != nil || credential.RuntimeInstanceID() == previous.RuntimeInstanceID() || !previous.RuntimeInstanceRetired() {
							t.Fatalf("failed to create replacement instance: %v", errRegister)
						}
					}
					req := core.Request{Model: "gpt-5.4-mini", Payload: payload}
					opts := core.Options{SourceFormat: translator.FormatClaude, Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
					if useWS && stream {
						opts.OriginalRequest = req.Payload
						req.Payload = translator.TranslateRequest(translator.FormatClaude, translator.FormatCodex, req.Model, req.Payload, true)
					}
					if stream {
						result, err := executor.ExecuteStream(t.Context(), credential.Clone(), req, opts)
						if err != nil {
							t.Fatal(err)
						}
						for chunk := range result.Chunks {
							if chunk.Err != nil {
								t.Fatal(chunk.Err)
							}
						}
					} else if _, err := executor.Execute(t.Context(), credential.Clone(), req, opts); err != nil {
						t.Fatal(err)
					}
				}
				if calls.Load() != 4 {
					t.Fatalf("calls = %d, want 4", calls.Load())
				}
			})
		}
	}
}
