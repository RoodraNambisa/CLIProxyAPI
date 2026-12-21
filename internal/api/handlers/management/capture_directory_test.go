package management

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

func TestCaptureDirectorySwitchResetsSession(t *testing.T) {
	h := new(Handler)
	defer h.captures.Close()
	cfg := &config.Config{AuthDir: "first"}
	h.publishRuntimeSnapshot(cfg)
	key := strings.Repeat("ab", 32)
	if _, err := h.captures.Start(key, requestcapture.Options{}, cfg.RemoteManagement.RequestCapture); err != nil {
		t.Fatal(err)
	}
	other := *cfg
	other.AuthDir = "second"
	h.publishRuntimeSnapshot(&other)
	if _, info := h.captures.Current(key); info != nil {
		t.Fatal("capture remained visible across a credential directory change")
	}
}
func TestCaptureDelayedStartUsesOriginalPolicy(t *testing.T) {
	h := new(Handler)
	defer h.captures.Close()
	cfg := &config.Config{}
	h.publishRuntimeSnapshot(cfg)
	next := *cfg
	next.AuthDir = "other"
	h.publishRuntimeSnapshot(&next)
	key := strings.Repeat("ab", 32)
	if err := h.beginCapture(cfg, key, requestcapture.Options{}); err != requestcapture.ErrConflict || h.captures.Active() != nil {
		t.Fatal("superseded request opened a session under new policy")
	}
}
