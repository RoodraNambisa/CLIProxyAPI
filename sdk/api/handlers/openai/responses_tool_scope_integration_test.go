package openai

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

type pairScopeFixture struct {
	websocketCompactionCaptureExecutor
}

func (e *pairScopeFixture) ExecuteStream(_ context.Context, _ *coreauth.Auth, req core.Request, _ core.Options) (*core.StreamResult, error) {
	e.mu.Lock()
	e.streamPayloads = append(e.streamPayloads, bytes.Clone(req.Payload))
	n := len(e.streamPayloads)
	e.mu.Unlock()
	chunks := make(chan core.StreamChunk, 1)
	chunks <- core.StreamChunk{Payload: fmt.Appendf(nil, `{"type":"response.completed","response":{"id":"scope-%d","status":"completed","output":[]}}`, n)}
	close(chunks)
	return &core.StreamResult{Chunks: chunks}, nil
}

func (e *pairScopeFixture) start(t *testing.T, id string) func(string) bool {
	t.Helper()
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(e)
	a := &coreauth.Auth{ID: id, Provider: e.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(id, a.Provider, []*registry.ModelInfo{{ID: "test-tool-scope"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router := gin.New()
	router.GET("/v1/responses", func(c *gin.Context) { c.Set("apiKey", "example-caller"); h.ResponsesWebsocket(c) })
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return func(input string) bool {
		t.Helper()
		c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", http.Header{"Session-Id": {"same"}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		body := fmt.Appendf(nil, `{"type":"response.create","model":"test-tool-scope","client_metadata":{"thread_id":"test-tool-scope"},"input":%s}`, input)
		if err := c.WriteMessage(websocket.TextMessage, body); err != nil {
			t.Fatal(err)
		}
		for {
			_, frame, err := c.ReadMessage()
			if err != nil {
				t.Fatal(err)
			}
			kind := gjson.GetBytes(frame, "type").Str
			if kind == "error" || kind == "response.failed" {
				t.Fatalf("unexpected %s", kind)
			}
			if responsesWebsocketTerminalEvent(kind) {
				break
			}
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		if len(e.streamPayloads) == 0 {
			t.Fatal("missing request")
		}
		return bytes.Contains(e.streamPayloads[len(e.streamPayloads)-1], []byte("local_fixture_call"))
	}
}
func TestResponsesWebsocketToolPairsFollowHandler(t *testing.T) {
	one := (&pairScopeFixture{}).start(t, "first-tool-service")
	two := (&pairScopeFixture{}).start(t, "second-tool-service")
	const pair = `[{"type":"function_call","name":"local_fixture_call","call_id":"same-call","arguments":"{}"},{"type":"function_call_output","call_id":"same-call","output":"ok"}]`
	const follow = `[{"type":"function_call_output","call_id":"same-call","output":"ok"},{"role":"user","content":"go"}]`
	if !one(pair) {
		t.Fatal("fixture tool not received")
	}
	if two(follow) {
		t.Error("tool pair crossed service boundaries")
	}
	if !one(follow) {
		t.Error("overlapping connections lost same-service tool pairing")
	}
}
