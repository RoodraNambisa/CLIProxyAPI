package openai

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

// Exercise both upgrades. The downstream handshake remains fixed while the
// effective upstream thread and UUID cache identity can change between turns.
func TestCodexWebsocketFrameIdentityAtUpstream(t *testing.T) {
	for _, kind := range []string{"api-key", "oauth", "passthrough", "device"} {
		t.Run(kind, func(t *testing.T) {
			type frame struct {
				connection int32
				headers    http.Header
				payload    []byte
			}
			frames := make(chan frame, 8)
			var connections, responses atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				index := connections.Add(1)
				for {
					_, body, errRead := conn.ReadMessage()
					if errRead != nil {
						return
					}
					frames <- frame{index, r.Header.Clone(), body}
					event := fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","status":"completed","output":[]}}`, responses.Add(1))
					if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(event)); errWrite != nil {
						return
					}
				}
			}))
			defer upstream.Close()
			cfg := &config.Config{Codex: config.CodexConfig{PassthroughPromptCacheKey: kind == "passthrough"}}
			m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			m.SetConfig(cfg)
			m.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
			a := &auth.Auth{ID: t.Name(), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"base_url": upstream.URL, "websockets": "true"}}
			if kind == "api-key" {
				a.Attributes["api_key"] = "fixture"
			} else {
				a.Metadata = map[string]any{"access_token": "fixture", "account_id": "fixture", "codex_fingerprint_mode": "off"}
				if kind == "device" {
					a.Metadata["codex_fingerprint_mode"] = "device"
				}
			}
			if _, err := m.Register(t.Context(), a); err != nil {
				t.Fatal(err)
			}
			registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: "gpt-5.4"}})
			defer registry.GetGlobalRegistry().UnregisterClient(a.ID)
			handler := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, m))
			router := gin.New()
			router.GET("/v1/responses", handler.ResponsesWebsocket)
			server := httptest.NewServer(router)
			defer server.Close()
			headers := http.Header{
				"Thread-Id": {"root"}, "X-Codex-Window-Id": {"root:1"}, "Session-Id": {"root-session"},
				"X-Codex-Exclude": {"one", "two"}, "X-Codex-Exclude-Stream-Fields": {"a", "b"},
				"X-Codex-Turn-Metadata": {`{"thread_id":"root","window_id":"root:1","turn_id":"old"}`},
			}
			if kind == "device" {
				headers.Set("Thread-Id", "initial")
				headers.Set("X-Codex-Window-Id", "initial:0")
				headers.Set("X-Codex-Turn-Metadata", `{"thread_id":"initial","window_id":"initial:0","turn_id":"old"}`)
			}
			client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", headers)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			first, second := uuid.NewString(), uuid.NewString()
			for i, step := range []struct {
				thread, key string
				connection  int32
			}{
				{"root", first, 1}, {"root", first, 1}, {"root", second, 2}, {"child", second, 3}, {"child", second, 3}, {"child", second, 3},
			} {
				meta := fmt.Sprintf(`{"thread_id":%q,"session_id":"%s-session","x-codex-window-id":"%s:1"}`, step.thread, step.thread, step.thread)
				body := fmt.Sprintf(`{"type":"response.create","model":"gpt-5.4","client_metadata":%s,"prompt_cache_key":%q,"input":[{"role":"user","content":"turn %d"}]}`, meta, step.key, i)
				if i == 4 {
					body = `{"type":"response.append","input":[{"role":"user","content":"next"}]}`
				}
				if i == 5 {
					body = `{"type":"response.create","previous_response_id":"resp_5","input":[{"role":"user","content":"more"}]}`
				}
				if errWrite := client.WriteMessage(websocket.TextMessage, []byte(body)); errWrite != nil {
					t.Fatal(errWrite)
				}
				_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
				for {
					_, event, errRead := client.ReadMessage()
					if errRead != nil {
						t.Fatal(errRead)
					}
					kind := gjson.GetBytes(event, "type").Str
					if kind == "error" || kind == "response.failed" {
						t.Fatalf("turn %d: %s", i, event)
					}
					if kind == "response.completed" {
						break
					}
				}
				got := <-frames
				h := got.headers
				if got.connection != step.connection || h.Get("Conversation_id") != step.key || gjson.GetBytes(got.payload, "prompt_cache_key").Str != step.key {
					t.Errorf("turn %d: connection=%d, cache aliases disagree with current turn or connection was not reused as expected", i, got.connection)
				}
				if h.Get("Thread-Id") != step.thread || h.Get("X-Codex-Window-Id") != step.thread+":1" || h.Get("Session_id") != step.thread+"-session" {
					t.Errorf("turn %d: thread=%q window=%q session=%q", i, h.Get("Thread-Id"), h.Get("X-Codex-Window-Id"), h.Get("Session_id"))
				}
				if (step.thread == "child" && strings.Contains(h.Get("X-Codex-Turn-Metadata"), "root")) || strings.Contains(h.Get("X-Codex-Turn-Metadata"), "initial") {
					t.Errorf("turn %d: inherited foreign turn metadata", i)
				}
				if !slices.Equal(h.Values("X-Codex-Exclude"), []string{"one", "two"}) || !slices.Equal(h.Values("X-Codex-Exclude-Stream-Fields"), []string{"a", "b"}) {
					t.Fatal("lost multi-value selectors")
				}
			}
		})
	}
}
