package executor

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCodexWebsocketCompressionNegotiation(t *testing.T) {
	on, off := true, false
	for _, tc := range []struct {
		name                           string
		setting                        *bool
		server, negotiated, compressed bool
	}{
		{"enabled", &on, true, true, true},
		{"default", nil, true, true, false},
		{"disabled", &off, true, false, false},
		{"declined", &on, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := make(chan bool, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				up := websocket.Upgrader{EnableCompression: tc.server}
				conn, err := up.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				_ = conn.UnderlyingConn().SetReadDeadline(time.Now().Add(3 * time.Second))
				var first [1]byte
				if _, err := conn.UnderlyingConn().Read(first[:]); err != nil {
					t.Error(err)
					return
				}
				wire <- first[0]&0x40 != 0
			}))
			defer server.Close()
			cfg := &config.Config{Codex: config.CodexConfig{WebsocketCompression: tc.setting}}
			cfg.ProxyURL = "direct"
			conn, resp, err := NewCodexWebsocketsExecutor(cfg).dialCodexWebsocket(t.Context(), &auth.Auth{Provider: "codex"}, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			if got := strings.Contains(resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate"); got != tc.negotiated {
				t.Fatalf("negotiated %t", got)
			}
			if err := conn.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("hello", 100))); err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-wire:
				if got != tc.compressed {
					t.Fatalf("RSV1 %t", got)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("missing frame")
			}
		})
	}
}
