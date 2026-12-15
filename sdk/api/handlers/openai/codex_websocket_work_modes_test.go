package openai

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

// Observe the actual response.create frames after both WebSocket upgrades.
func TestCodexWebsocketWorkModeContinuations(t *testing.T) {
	for _, route := range []string{"oauth", "api", "api-fold", "api-compat", "api-compat-fold"} {
		t.Run(route, func(t *testing.T) {
			compat := strings.Contains(route, "-compat")
			fold := strings.HasSuffix(route, "-fold")
			var connections, calls atomic.Int32
			frames := make(chan []byte, 8)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				connections.Add(1)
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				for {
					_, body, errRead := conn.ReadMessage()
					if errRead != nil {
						return
					}
					n := calls.Add(1)
					frames <- body
					output := "[]"
					if n == 5 {
						output = `[{"type":"function_call","name":"lookup","call_id":"call_fixture","arguments":"{}","status":"completed"}]`
					}
					event := fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","status":"completed","output":%s}}`, n, output)
					if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(event)); errWrite != nil {
						return
					}
				}
			}))
			defer upstream.Close()
			const model = "work-mode-fixture"
			support := &registry.ThinkingSupport{Levels: []string{"low", "medium", "high", "max"}, Modes: []string{"ultra", "persistent"}}
			cfg := &config.Config{}
			a := &auth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Status: auth.StatusActive, Attributes: map[string]string{"base_url": upstream.URL, "websockets": "true"}}
			if route == "oauth" {
				a.Metadata = map[string]any{"access_token": "fixture", "codex_fingerprint_mode": "off"}
			} else {
				a.Attributes["api_key"] = "fixture"
				cfg.CodexKey = []config.CodexKey{{APIKey: "fixture", BaseURL: upstream.URL, Models: []config.CodexModel{
					{Name: model, Thinking: support, SupportConfigurationUpdate: !fold, IsCompat: compat},
				}}}
			}
			manager := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			manager.SetConfig(cfg)
			manager.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
			if _, err := manager.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
				t.Fatal(err)
			}
			// The API model's declaration takes precedence over this catalog entry.
			registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: model, Thinking: support, SupportConfigurationUpdate: true}})
			defer registry.GetGlobalRegistry().UnregisterClient(a.ID)
			handler := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager))
			router := gin.New()
			router.GET("/v1/responses", handler.ResponsesWebsocket)
			server := httptest.NewServer(router)
			defer server.Close()
			client, _, err := (&websocket.Dialer{}).Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			const (
				start    = `{"type":"response.create","model":"work-mode-fixture",`
				baseline = `"reasoning":{"effort":"high"},"tools":[{"type":"namespace","name":"clock","tools":[{"type":"function","name":"curr_time"},{"type":"function","name":"sleep"}]}],`
				deadline = `"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"},{"type":"function","name":"lookup","parameters":{"type":"object"}}],`
			)
			turns := []struct {
				request, effort, update string
			}{
				{start + baseline + `"input":[{"role":"user","content":"start"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`, "high", "high"},
				{start + baseline + `"previous_response_id":"resp_1","input":[{"role":"user","content":"continue"},{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`, "high", "disabled"},
				{start + baseline + `"previous_response_id":"resp_2","input":[{"role":"user","content":"restore"},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`, "high", "high"},
				{start + baseline + `"previous_response_id":"resp_3","input":[{"role":"user","content":"maximum"},{"type":"configuration_update","reasoning":{"effort":"max"}}]}`, "high", "max"},
				{start + deadline + `"input":[{"role":"user","content":"start public turn"}]}`, "", ""},
				{start + deadline + `"previous_response_id":"resp_5","input":[{"type":"function_call_output","call_id":"call_fixture","output":"ready"},{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`, "", ""},
				{start + `"input":[{"role":"user","content":"new"},{"type":"reasoning","encrypted_content":""}]}`, "", ""},
			}
			for i, turn := range turns {
				if errWrite := client.WriteMessage(websocket.TextMessage, []byte(turn.request)); errWrite != nil {
					t.Fatal(errWrite)
				}
				for {
					_, event, errRead := client.ReadMessage()
					if errRead != nil {
						t.Fatal(errRead)
					}
					if kind := gjson.GetBytes(event, "type").Str; responsesWebsocketTerminalEvent(kind) {
						if kind != "response.completed" {
							t.Fatalf("turn %d: %s", i, event)
						}
						break
					}
				}
				if connections.Load() != 1 || int(calls.Load()) != i+1 {
					t.Fatalf("turn %d: connections=%d frames=%d", i, connections.Load(), calls.Load())
				}
				frame := gjson.ParseBytes(<-frames)
				sent := gjson.Parse(turn.request)
				count := sent.Get("input.#").Int()
				if fold && turn.update != "" {
					turn.effort, turn.update, count = turn.update, "", count-1
				}
				if i == len(turns)-1 && frame.Get("input.1.encrypted_content").Exists() != compat {
					t.Fatalf("reasoning signature did not follow is-compat: %s", frame.Raw)
				}
				if frame.Get("type").Str != "response.create" || frame.Get("model").Str != model ||
					frame.Get("input.#").Int() != count || frame.Get("reasoning.effort").Str != turn.effort ||
					frame.Get("reasoning.effort").Exists() != (turn.effort != "") || frame.Get("input.1.reasoning.effort").Str != turn.update {
					t.Fatalf("turn %d: unexpected upstream frame %s", i, frame.Raw)
				}
				for _, path := range []string{"previous_response_id", "tools", "input.0", "reasoning.experimental", "input.1.reasoning.experimental"} {
					if got, want := frame.Get(path).Raw, sent.Get(path).Raw; got != want {
						t.Errorf("turn %d: %s = %s, want %s", i, path, got, want)
					}
				}
			}
		})
	}
}
