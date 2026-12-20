package live

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/tidwall/gjson"
)

func requireRealtimeRejection(t *testing.T, response *http.Response, err error, want string) {
	t.Helper()
	if err == nil || response == nil {
		t.Fatalf("expected local rejection %q, got %v", want, err)
	}
	defer closeRealtimeResponse(response)
	b, _ := io.ReadAll(response.Body)
	if response.StatusCode != 400 || gjson.GetBytes(b, "error.code").String() != want {
		t.Fatalf("expected 400 %s, got %d %s", want, response.StatusCode, b)
	}
}

func TestNativeRealtimeTransportMismatchPrecedesDial(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	var calls atomic.Int32
	h, m, endpoint, id := newDirectLiveFixture(t, cfg, func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(500) })
	for _, name := range []string{"gpt-live-1", "gpt-live-1.1", "gpt-live-1.2", "gpt-live-1.1-codex", "gpt-live-1.2-codex"} {
		conn, resp, err := liveTestDial(t, endpoint+"?model="+name, "fixture-caller")
		if conn != nil {
			closeRealtimeSocket(conn)
		}
		requireRealtimeRejection(t, resp, err, "realtime_webrtc_required")
	}
	token, _ := scopedLiveToken(t, h, registry.CodexLiveV3ModelID)
	temp := serveClientSecretDirect(t, h)
	conn, resp, err := websocket.DefaultDialer.Dial(temp, http.Header{"Authorization": {"Bearer " + token}})
	if conn != nil {
		closeRealtimeSocket(conn)
	}
	requireRealtimeRejection(t, resp, err, "realtime_webrtc_required")
	a, _ := m.GetByID(id)
	a.Prefix = "team"
	if _, err = m.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	m.SetOAuthModelAlias(map[string][]config.OAuthModelAlias{"codex": {{Name: "gpt-live-1.2", Alias: "voice"}}})
	registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "team/voice", UpstreamID: "gpt-live-1.2", Type: registry.CodexRealtimeModelType}})
	conn, resp, err = liveTestDial(t, endpoint+"?model=team%2Fvoice", "fixture-caller")
	if conn != nil {
		closeRealtimeSocket(conn)
	}
	requireRealtimeRejection(t, resp, err, "realtime_webrtc_required")
	if calls.Load() != 0 {
		t.Fatalf("incompatible call reached the upstream %d times", calls.Load())
	}
}

func TestNativeRealtimeRejectsTextAndProjectEnvelope(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	var calls atomic.Int32
	h, _, _, id := newLiveCallsFixture(t, cfg, func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(500) })
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(id, "codex", append(registry.GetCodexRealtimeModels(), &registry.ModelInfo{ID: "text-model", Type: "codex"}))
	for _, tc := range []struct{ body, code string }{
		{`{"sdp":"v=0","session":{"model":"text-model"}}`, "realtime_model_unsupported"},
		{`{"session":{"model":"gpt-live-1.2"},"transport":{"type":"webrtc","sdp":"v=0"}}`, "invalid_realtime_request"},
	} {
		response := callHandlerRequest(t, h, "/v1/live", "application/json", strings.NewReader(tc.body))
		if response.Code != 400 || gjson.GetBytes(response.Body.Bytes(), "error.code").String() != tc.code {
			t.Errorf("status=%d body=%s", response.Code, response.Body)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("sent %d invalid offers", calls.Load())
	}
}
