package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCooldownYAML(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("port: 8080\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.SaveCooldownStatus = true
	cfg.ModelLevelCooling = map[string]bool{"codex": false}
	cfg.TransientErrorCooldownSeconds = -1
	if err := SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	got, err := LoadConfig(path)
	if err != nil || len(got.ModelLevelCooling) != 1 || got.ModelLevelCooling["codex"] || !got.SaveCooldownStatus || got.TransientErrorCooldownSeconds != -1 {
		t.Fatalf("round trip failed %v", err)
	}
	cfg.ModelLevelCooling = nil
	if err := SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	got, err = LoadConfig(path)
	if err != nil || len(got.ModelLevelCooling) > 0 {
		t.Fatal("obsolete override remained")
	}
	cfg.TransientErrorCooldownSeconds = -2
	if cfg.ValidateCooldownPolicy() == nil {
		t.Fatal("accepted invalid transient cooldown")
	}
}
