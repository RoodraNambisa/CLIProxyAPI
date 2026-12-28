package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func TestGetConfigCodexMediaRetainsPublicFieldsAndHidesICESecrets(t *testing.T) {
	cfg := &config.Config{Codex: config.CodexConfig{LiveMediaRelay: config.CodexLiveMediaRelayConfig{
		Mode: config.LiveMediaAuto, Enabled: true, MaxSessions: 32,
		ICEServers: []config.CodexLiveICEServer{{URLs: []string{"turn:fixture.invalid"}, Username: "user-fixture", Credential: "secret-fixture"}},
	}}}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/config", nil)
	h.GetConfig(c)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "turn:fixture.invalid") {
		t.Fatalf("media config GET failed: %d", w.Code)
	}
	var got struct {
		Modes bool `json:"webrtc-modes-supported"`
		Codex struct {
			Relay config.CodexLiveMediaRelayConfig `json:"live-media-relay"`
		} `json:"codex"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || !got.Modes || got.Codex.Relay.EffectiveMode() != config.LiveMediaAuto {
		t.Fatal("configuration did not advertise the active transport policy")
	}
	if strings.Contains(w.Body.String(), "secret-fixture") || strings.Contains(w.Body.String(), "user-fixture") {
		t.Fatal("media config JSON exposed ICE credentials")
	}
	if cfg.Codex.LiveMediaRelay.ICEServers[0].Credential != "secret-fixture" {
		t.Fatal("config GET erased stored ICE credentials")
	}
}

func TestGetConfigCodexRealtimeModelsAreCapabilities(t *testing.T) {
	cfg := &config.Config{}
	cfg.Multimedia.LiveSessions = true
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/config", nil)
	h.GetConfig(c)
	var got struct {
		Live      []string                           `json:"project-live-models"`
		Project   []registry.ProjectMediaCapability  `json:"project-media-models"`
		Websocket bool                               `json:"project-live-websocket-supported"`
		CodexAPI  bool                               `json:"codex-api-live-sessions-supported"`
		Models    []registry.CodexRealtimeCapability `json:"codex-realtime-models"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Live, []string{"gpt-live-1.1", "gpt-live-1.2"}) || !slices.Equal(got.Project, registry.ProjectMediaCapabilities()) {
		t.Fatal("missing project catalog")
	}
	if w.Code != 200 || !got.Websocket || !got.CodexAPI || !slices.Equal(got.Models, registry.CodexRealtimeCapabilities()) || cfg.Codex.LiveEnabled {
		t.Fatal("OAuth capabilities must not depend on either enable switch or expose credential data")
	}
}
