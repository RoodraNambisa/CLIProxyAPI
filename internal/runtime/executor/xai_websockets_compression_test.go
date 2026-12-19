package executor

import (
	"bufio"
	"bytes"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"gopkg.in/yaml.v3"
)

// Observe RSV1 without consuming the frame that the server must decompress.
type xaiFrameProbe struct {
	net.Conn
	seen, compressed bool
}

func (p *xaiFrameProbe) Read(b []byte) (int, error) {
	n, err := p.Conn.Read(b)
	if n > 0 && !p.seen {
		p.seen, p.compressed = true, b[0]&0x40 != 0
	}
	return n, err
}

type xaiUpgradeProbe struct {
	http.ResponseWriter
	frame xaiFrameProbe
}

func (p *xaiUpgradeProbe) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := p.ResponseWriter.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, err
	}
	p.frame.Conn = conn
	return &p.frame, bufio.NewReadWriter(bufio.NewReader(&p.frame), rw.Writer), nil
}

func TestXAIWebsocketCompressionRoundTrip(t *testing.T) {
	payload := make([]byte, 96<<10)
	random := rand.New(rand.NewSource(6905))
	for i := range payload {
		payload[i] = byte(' ' + random.Intn(95))
	}
	for _, tc := range []struct {
		name, setting                  string
		server, negotiated, compressed bool
	}{
		{"unset", "", true, true, false},
		{"disabled", "false", true, false, false},
		{"enabled", "true", true, true, true},
		{"declined", "true", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			if tc.setting != "" {
				if err := yaml.Unmarshal([]byte("codex:\n  websocket-compression: "+tc.setting+"\n"), cfg); err != nil {
					t.Fatal(err)
				}
			}
			// The independent HTTP zstd option cannot enable WebSocket writes.
			cfg.XAI.RequestCompression = "auto"
			done := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				probe := &xaiUpgradeProbe{ResponseWriter: w}
				up := websocket.Upgrader{EnableCompression: tc.server, ReadBufferSize: 1024}
				conn, err := up.Upgrade(probe, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				kind, body, err := conn.ReadMessage()
				if err != nil {
					t.Error(err)
					return
				}
				if !probe.frame.seen || probe.frame.compressed != tc.compressed {
					t.Errorf("compressed frame = %t, want %t", probe.frame.compressed, tc.compressed)
				}
				if errWrite := conn.WriteMessage(kind, body); errWrite != nil {
					t.Error(errWrite)
				}
			}))
			defer server.Close()
			auth := &cliproxyauth.Auth{Provider: "xai", ProxyURL: "direct"}
			target := "ws" + strings.TrimPrefix(server.URL, "http")
			conn, resp, handshake, err := NewXAIWebsocketsExecutor(cfg).dialXAIWebsocket(t.Context(), auth, target, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			if handshake == nil {
				t.Fatal("missing handshake for nil request headers")
			}
			var offered bool
			for _, header := range handshake.Headers {
				if strings.EqualFold(header.Name, "Sec-WebSocket-Extensions") {
					offered = true
				}
			}
			if offered != (tc.setting != "false") {
				t.Errorf("handshake reported compression offer = %t", offered)
			}
			if negotiated := strings.Contains(resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate"); negotiated != tc.negotiated {
				t.Errorf("negotiated = %t, want %t", negotiated, tc.negotiated)
			}
			if errWrite := conn.WriteMessage(websocket.TextMessage, payload); errWrite != nil {
				t.Fatal(errWrite)
			}
			kind, echoed, err := conn.ReadMessage()
			<-done
			if err != nil || kind != websocket.TextMessage || !bytes.Equal(echoed, payload) {
				t.Fatalf("echo kind = %d, size = %d, error = %v", kind, len(echoed), err)
			}
		})
	}
}
