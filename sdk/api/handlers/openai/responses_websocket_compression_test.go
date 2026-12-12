package openai

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestResponsesWebsocketCompressionReload(t *testing.T) {
	base := handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil)
	handler := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/", handler.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()
	for _, tc := range []struct{ enabled, offer bool }{{false, true}, {true, true}, {true, false}, {false, true}} {
		base.UpdateClients(&config.SDKConfig{CodexWebsocketCompression: tc.enabled})
		dialer := websocket.Dialer{EnableCompression: tc.offer}
		conn, resp, err := dialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate"); got != (tc.enabled && tc.offer) {
			t.Errorf("unexpected negotiation %t for %+v", got, tc)
		}
		_ = conn.Close()
	}
}
