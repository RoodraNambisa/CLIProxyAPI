package executor

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestWebSearchResultsAcrossActualTurns(t *testing.T) {
	for _, provider := range []string{"codex", "claude"} {
		for _, stream := range []bool{false, true} {
			t.Run(provider+map[bool]string{true: "-stream"}[stream], func(t *testing.T) {
				const result = `[{"type":"web_search_result","url":"https://fixture.invalid","encrypted_content":"opaque"}]`
				captured := make(chan []byte, 1)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					captured <- body
					w.Header().Set("Content-Type", "text/event-stream")
					events := []string{
						`{"type":"response.output_item.done","output_index":0,"item":{"type":"web_search_call","id":"ws_srvtoolu_a","status":"completed","action":{"type":"search","query":"example"},"results":` + result + `}}`,
						`{"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}`,
					}
					if provider == "claude" {
						events = []string{
							`{"type":"message_start","message":{"id":"r","role":"assistant"}}`,
							`{"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use","id":"srvtoolu_a","name":"web_search","input":{}}}`,
							`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"query\":\"example\"}"}}`,
							`{"type":"content_block_stop","index":0}`,
							`{"type":"content_block_start","index":1,"content_block":{"type":"web_search_tool_result","tool_use_id":"srvtoolu_a","content":` + result + `}}`,
							`{"type":"content_block_stop","index":1}`,
							`{"type":"message_delta","delta":{"stop_reason":"end_turn"}}`, `{"type":"message_stop"}`,
						}
					}
					for _, event := range events {
						_, _ = io.WriteString(w, "data: "+event+"\n\n")
					}
				}))
				defer server.Close()
				cfg := &config.Config{}
				cfg.Client.Codex.WebSearchResultCache.Enabled = true
				var exec auth.ProviderExecutor = NewCodexExecutor(cfg)
				if provider == "claude" {
					exec = NewClaudeExecutor(cfg)
				}
				cred := &auth.Auth{ID: t.Name(), Provider: provider, ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
				turn := func(input string) []byte {
					req := core.Request{Model: "fixture", Payload: []byte(`{"tools":[{"type":"web_search"}],"input":[` + input + `{"type":"message","role":"user","content":"question"}]}`)}
					opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream, Headers: http.Header{"Session-Id": {t.Name()}}}
					var received bytes.Buffer
					if stream {
						res, err := exec.ExecuteStream(t.Context(), cred, req, opts)
						if err != nil {
							t.Fatal(err)
						}
						for chunk := range res.Chunks {
							if chunk.Err != nil {
								t.Fatal(chunk.Err)
							}
							received.Write(chunk.Payload)
						}
					} else {
						res, err := exec.Execute(t.Context(), cred, req, opts)
						if err != nil {
							t.Fatal(err)
						}
						received.Write(res.Payload)
					}
					if !strings.Contains(received.String(), "ws_srvtoolu_a") || !strings.Contains(received.String(), "opaque") {
						t.Fatalf("missing search result: %s", received.String())
					}
					return <-captured
				}
				first := turn("")
				if provider == "codex" && !strings.Contains(gjson.GetBytes(first, "include").Raw, "web_search_call.results") {
					t.Fatal(string(first))
				}
				wire := turn(`{"type":"web_search_call","id":"ws_srvtoolu_a","action":{"type":"search","query":"example"}},`)
				path := "input.0.results.0.encrypted_content"
				if provider == "claude" {
					path = "messages.0.content.1.content.0.encrypted_content"
				}
				if gjson.GetBytes(wire, path).Str != "opaque" {
					t.Fatalf("missing replay %s", wire)
				}
			})
		}
	}
}
