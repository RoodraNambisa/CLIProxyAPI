package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCodexClientSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, tc := range []struct {
		policy string
		valid  bool
	}{
		{"enabled: true, ttl: 2h, limit: 3", true}, {"ttl: bad", false}, {"ttl: -3h", false}, {"limit: 65537", false},
	} {
		if err := os.WriteFile(path, []byte("client:\n  codex:\n    future-option: kept\n    enable-apply-patch: true\n    enable-tool-search: true\n    web-search-result-cache: {"+tc.policy+"}\n"), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(path)
		if (err == nil) != tc.valid {
			t.Fatalf("%s: %v", tc.policy, err)
		}
		if !tc.valid {
			continue
		}
		settings := cfg.Client.Codex
		ttl, limit, _ := settings.WebSearchResultCache.Policy()
		if !settings.EnableApplyPatch || !settings.EnableToolSearch || !settings.WebSearchResultCache.Enabled || ttl != 2*time.Hour || limit != 3 {
			t.Fatal(settings)
		}
		cfg.Client.Codex.EnableApplyPatch = false
		if err = SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		buf, _ := os.ReadFile(path)
		reloaded, err := LoadConfig(path)
		if err != nil || reloaded.Client.Codex.EnableApplyPatch || !strings.Contains(string(buf), "future-option: kept") {
			t.Fatalf("%v %s", err, buf)
		}
	}
}
