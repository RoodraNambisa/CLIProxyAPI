package api

import (
	"bytes"
	"github.com/klauspost/compress/zstd"
	codexlive "github.com/router-for-me/CLIProxyAPI/v6/internal/client/codex/live"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func TestServerLiveSessionsAuthAndIndependentReload(t *testing.T) {
	defaults, err := config.ParseConfigBytes([]byte("{}\n"))
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.Debug = false
		cfg.Multimedia = defaults.Multimedia
	})
	t.Cleanup(s.codexLive.Close)

	reload := func(sessions, voice bool) {
		t.Helper()
		next, err := config.Clone(s.currentConfig())
		if err != nil {
			t.Fatal(err)
		}
		next.Multimedia.LiveSessions = sessions
		next.Codex.LiveEnabled = voice
		if err := s.UpdateClients(next); err != nil {
			t.Fatal(err)
		}
	}
	// An empty envelope reaches validation only after both authentication
	// and admission, without starting a WebRTC connection.
	check := func(key string, status int, code string) {
		t.Helper()
		w := liveSecretAPIRequest(s, http.MethodPost, "/v1/live/sessions", key, `{}`)
		got := gjson.GetBytes(w.Body.Bytes(), "error.code").String()
		if w.Code != status || got != code {
			t.Fatalf("Live session status/code = %d/%q, want %d/%q", w.Code, got, status, code)
		}
	}
	checkWebsocket := func(key string, status int) {
		t.Helper()
		w := liveSecretAPIRequest(s, http.MethodGet, "/v1/live/sessions", key, "")
		if w.Code != status {
			t.Fatalf("project websocket: got %d want %d", w.Code, status)
		}
	}
	checkWebsocket("", http.StatusUnauthorized)
	checkWebsocket("test-key", http.StatusNotFound)
	check("", http.StatusUnauthorized, "")
	check("test-key", http.StatusNotFound, "")

	reload(false, true)
	check("test-key", http.StatusNotFound, "")
	check(issueLiveAPISecret(t, s, false), http.StatusUnauthorized, "")
	reload(true, true)
	check("", http.StatusUnauthorized, "")
	check("unknown-key", http.StatusUnauthorized, "")
	check(issueLiveAPISecret(t, s, false), http.StatusUnauthorized, "")
	check("test-key", http.StatusBadRequest, "invalid_live_request")

	checkWebsocket(issueLiveAPISecret(t, s, false), http.StatusUnauthorized)
	checkWebsocket("test-key", http.StatusUpgradeRequired)
	reload(true, false)
	checkWebsocket("test-key", http.StatusUpgradeRequired)
	check("test-key", http.StatusBadRequest, "invalid_live_request")
	w := liveAPIPost(s, "/v1/live", true)
	if w.Code != http.StatusServiceUnavailable || gjson.GetBytes(w.Body.Bytes(), "error.code").String() != "codex_live_disabled" {
		t.Fatalf("legacy voice admission changed: %d %s", w.Code, w.Body.String())
	}
	reload(false, false)
	check("test-key", http.StatusNotFound, "")
}

func TestMediaEnvelopeBoundedBeforeAudit(t *testing.T) {
	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.Multimedia.CodexVideo = true
		cfg.Multimedia.LiveSessions = true
	})
	t.Cleanup(s.codexLive.Close)
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	compressed := string(encoder.EncodeAll(bytes.Repeat([]byte(" "), codexlive.MaxLiveEnvelope+1), nil))
	for _, tc := range []struct {
		path, encoding, content string
		status                  int
	}{
		{"/v1/live/sessions", "zstd", compressed, 413},
		{"/v1/live/sessions", "", strings.Repeat(" ", codexlive.MaxLiveEnvelope+1), 413},
		{"/v1/files", "zstd", compressed, 415},
	} {
		r := httptest.NewRequest("POST", tc.path, strings.NewReader(tc.content))
		r.Header.Set("Authorization", "Bearer test-key")
		r.Header.Set("Content-Encoding", tc.encoding)
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("POST %s encoding=%q got %d want %d", tc.path, tc.encoding, w.Code, tc.status)
		}
	}
}
