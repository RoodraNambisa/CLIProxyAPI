package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMediaAndCooldownSaveRestoresZeros(t *testing.T) {
	const source = `# user comment
multimedia:
  live-sessions: true
  codex-video: true
codex:
  live-media-relay:
    max-video-kbps: 6100
routing:
  cooldown:
    unknown-keep: 42
    status-code: 529
`
	for _, diff := range []bool{false, true} {
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(source), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := ParseConfigBytes([]byte(source))
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.Multimedia.CodexVideo || !cfg.Multimedia.LiveSessions || cfg.Codex.LiveMediaRelay.MaxVideoKbps != 6100 || cfg.Routing.Cooldown.StatusCode != 529 {
			t.Fatal("media config not read")
		}
		before, err := ParseConfigBytes([]byte(source))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Multimedia = MultimediaConfig{}
		cfg.Codex.LiveMediaRelay.MaxVideoKbps = 0
		cfg.Routing.Cooldown.StatusCode = 0
		if diff {
			err = SaveConfigChangesFromSnapshot(file, cfg, before, []byte(source))
		} else {
			err = SaveConfigPreserveComments(file, cfg)
		}
		if err != nil {
			t.Fatalf("save diff=%t: %v", diff, err)
		}
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		reloaded, err := ParseConfigBytes(b)
		if err != nil {
			t.Fatal(err)
		}
		if reloaded.Multimedia.CodexVideo || reloaded.Multimedia.LiveSessions || reloaded.Codex.LiveMediaRelay.MaxVideoKbps != 0 || reloaded.Routing.Cooldown.StatusCode != 0 || !strings.Contains(string(b), "# user comment") || !strings.Contains(string(b), "unknown-keep: 42") {
			t.Fatalf("diff=%t: disabling media, resetting codes, or preserving unrelated config failed: %s", diff, b)
		}
	}
}

func TestMediaAndCooldownYAMLTypes(t *testing.T) {
	for _, s := range []string{
		"multimedia: {live-sessions: on}", "multimedia: {codex-video: 'false'}",
		"multimedia: {codex-video: 1}", "multimedia: {live-sessions: null}",
		"routing: {cooldown: {status-code: 429.5}}", "routing: {cooldown: {status-code: 503.0}}",
		"routing: {cooldown: {status-code: '503'}}",
	} {
		if _, err := ParseConfigBytes([]byte(s)); err == nil {
			t.Errorf("invalid media configuration accepted: %s", s)
		}
	}
	cfg, err := ParseConfigBytes([]byte(`media-defaults: &media {live-sessions: true, codex-video: true}
multimedia: {<<: *media, codex-video: false}
shared: &policy {status-code: 529}
routing: {cooldown: {<<: *policy}}
`))
	if err != nil || !cfg.Multimedia.LiveSessions || cfg.Multimedia.CodexVideo || cfg.Routing.Cooldown.StatusCode != 529 {
		t.Fatalf("unexpected merged media flags or status: %v", err)
	}
}
