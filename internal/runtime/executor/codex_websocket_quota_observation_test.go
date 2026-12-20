package executor

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// A final quota snapshot hides duplicate publications of the same sample.
// Count observations at the public non-streaming execution boundary instead.
func TestCodexWebsocketExecuteObservesQuotaFrameOnce(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, err = conn.ReadMessage(); err != nil {
			t.Error(err)
			return
		}
		for _, frame := range []string{
			`{"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":37,"window_minutes":300,"reset_after_seconds":0}}}`,
			`{"type":"response.completed","response":{"id":"quota-test","status":"completed","output":[]}}`,
		} {
			if err = conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	t.Cleanup(server.Close)

	auth := &coreauth.Auth{
		ID: t.Name(), Provider: "codex", ProxyURL: "direct",
		Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL, "websockets": "true"},
	}
	var observations atomic.Int32
	ctx := core.WithCodexQuotaObserver(t.Context(), func(id, _, source string, headers http.Header) {
		if source != "websocket" {
			return
		}
		if id != auth.ID || headers.Get("X-Codex-Primary-Used-Percent") != "37" {
			t.Error("unexpected WebSocket quota sample")
		}
		observations.Add(1)
	})
	req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":[]}`)}
	resp, err := NewCodexWebsocketsExecutor(&config.Config{}).Execute(ctx, auth, req, core.Options{SourceFormat: translator.FormatOpenAIResponse})
	if err != nil || gjson.GetBytes(resp.Payload, "id").Str != "quota-test" {
		t.Fatalf("did not collect the completion after the quota frame: %v", err)
	}
	if got := observations.Load(); got != 1 {
		t.Fatalf("one codex.rate_limits frame produced %d quota observations, want 1", got)
	}
}
