package api

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func TestCodexSteeringConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, value := range []string{`"true"`, "yes", "1", "[]", "true", "false"} {
		if err := os.WriteFile(path, []byte("codex:\n  response-steering: "+value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.LoadConfig(path)
		if value != "true" && value != "false" {
			if err == nil {
				t.Fatalf("invalid flag %s accepted", value)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		snapshot := sdkHandlerConfig(cfg)
		if snapshot.CodexResponseSteering != (value == "true") {
			t.Fatal("missing runtime policy")
		}
		raw, err := json.Marshal(cfg)
		if err != nil || !gjson.GetBytes(raw, "codex.response-steering").Exists() || !gjson.GetBytes(raw, "codex.stream-bootstrap-timeout").Exists() {
			t.Fatal("missing config capability fields")
		}
		if err = config.SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		saved, err := config.LoadConfig(path)
		if err != nil || saved.Codex.ResponseSteering != cfg.Codex.ResponseSteering {
			t.Fatal("lost steering setting")
		}
	}
}

func TestCodexWebsocketSettingsReload(t *testing.T) {
	s := newTestServerWithConfig(t, func(cfg *config.Config) { cfg.Codex.StreamBootstrapTimeout = "12s" })
	old := s.handlers.ConfigSnapshot()
	next, err := config.Clone(s.currentConfig())
	if err != nil {
		t.Fatal(err)
	}
	next.Codex.ResponseSteering = true
	next.Codex.StreamBootstrapTimeout = "-2s"
	if err = s.UpdateClients(next); err == nil || s.handlers.ConfigSnapshot().CodexResponseSteering {
		t.Fatal("invalid bootstrap ceiling partially applied")
	}
	next.Codex.StreamBootstrapTimeout = "20s"
	if err = s.UpdateClients(next); err != nil {
		t.Fatal(err)
	}
	if old.CodexResponseSteering || !s.handlers.ConfigSnapshot().CodexResponseSteering {
		t.Fatal("reload did not isolate handler settings")
	}
}
