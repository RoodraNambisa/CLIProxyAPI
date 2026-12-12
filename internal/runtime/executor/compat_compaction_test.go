package executor

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCompatCompactionManagerToWire(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{true: "stream", false: "http"}[stream], func(t *testing.T) {
			captured := make(chan []byte, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				captured <- body
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+`{"type":"response.completed","response":{"id":"up","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"retained summary"}]}],"usage":{"input_tokens":15,"output_tokens":5,"total_tokens":20,"input_tokens_details":{"cached_tokens":4}}}}`+"\n\n")
			}))
			t.Cleanup(server.Close)
			cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: server.URL, Models: []config.CodexModel{{Name: "upstream", Alias: "fixture-compat", IsCompat: true}}}}}
			manager := auth.NewManager(nil, nil, nil)
			manager.SetConfig(cfg)
			manager.RegisterExecutor(NewCodexAutoExecutor(cfg))
			_, err := manager.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL, "websockets": "true"}})
			if err != nil {
				t.Fatal(err)
			}
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(t.Name(), "codex", []*registry.ModelInfo{{ID: "fixture-compat"}})
			t.Cleanup(func() { reg.UnregisterClient(t.Name()) })
			payload := []byte(`{"model":"fixture-compat","instructions":"keep","tools":[{"type":"function","name":"do"}],"tool_choice":"required","client_metadata":{"cpa_session_instructions":"start"},"input":[{"type":"message","role":"user","content":"complete history"},{"type":"compaction_trigger"}]}`)
			req := core.Request{Model: "fixture-compat", Payload: payload}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream, OriginalRequest: payload, Metadata: map[string]any{core.CallerScopeMetadataKey: "client"}}
			var response gjson.Result
			if stream {
				result, err := manager.ExecuteStream(core.WithDownstreamWebsocket(t.Context()), []string{"codex"}, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				var kinds []string
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						t.Fatal(chunk.Err)
					}
					if core.IsSuccessfulStreamTerminalChunk(chunk) {
						continue
					}
					_, d, _ := bytes.Cut(chunk.Payload, []byte("\ndata: "))
					event := gjson.ParseBytes(d)
					kinds = append(kinds, event.Get("type").Str)
					if event.Get("type").Str == "response.completed" {
						response = event.Get("response")
					}
				}
				if strings.Join(kinds, ",") != "response.created,response.in_progress,response.output_item.added,response.output_item.done,response.completed" {
					t.Fatal(kinds)
				}
			} else {
				result, err := manager.Execute(t.Context(), []string{"codex"}, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				response = gjson.ParseBytes(result.Payload)
			}
			if len(captured) != 1 {
				t.Fatal("expected one summary call")
			}
			wire := gjson.ParseBytes(<-captured)
			if wire.Get("input.0.content").Str != "complete history" || !strings.Contains(wire.Get("input.1.content.0.text").Str, "Summarize") || wire.Get("tools").Exists() || wire.Get("client_metadata.cpa_session_instructions").Exists() || wire.Get("tool_choice").Exists() {
				t.Fatal(wire.Raw)
			}
			item := response.Get("output.0")
			if item.Get("type").Str != "compaction" || !strings.HasPrefix(item.Get("encrypted_content").Str, core.LocalCompactionPrefix) || strings.Contains(response.Raw, "retained summary") || response.Get("usage.input_tokens_details.cached_tokens").Int() != 4 {
				t.Fatal(response.Raw)
			}
			req.Payload = []byte(`{"input":[` + item.Raw + `,{"type":"message","role":"user","content":"next"}]}`)
			opts.OriginalRequest = req.Payload
			opts.Stream = false
			if _, err = manager.Execute(t.Context(), []string{"codex"}, req, opts); err != nil {
				t.Fatal(err)
			}
			replayed := gjson.ParseBytes(<-captured)
			if replayed.Get("input.0.role").Str != "developer" || !strings.Contains(replayed.Get("input.0.content.0.text").Str, "retained summary") || replayed.Get("input.1.content").Str != "next" {
				t.Fatal(replayed.Raw)
			}
			opts.Metadata[core.CallerScopeMetadataKey] = "other"
			if _, err = manager.Execute(t.Context(), []string{"codex"}, req, opts); err == nil || len(captured) != 0 {
				t.Fatal("another caller replayed capsule")
			}
		})
	}
}
