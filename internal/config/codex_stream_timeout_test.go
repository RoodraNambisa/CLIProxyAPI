package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCodexStreamBootstrapTimeout(t *testing.T) {
	for _, v := range []string{"", "none", "never", "0s", "0", "off", "unlimited", "disabled", "20s", "1.5s", "-1s", "20", "oops", "9999999999h"} {
		t.Run(v, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("codex:\n  stream-bootstrap-buffering: true\n  stream-bootstrap-timeout: \""+v+"\"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			invalid := v == "-1s" || v == "20" || v == "oops" || v == "9999999999h"
			if (err != nil) != invalid {
				t.Fatalf("err=%v", err)
			}
			if invalid {
				bad := &Config{Codex: CodexConfig{StreamBootstrapTimeout: v}}
				if err = SaveConfigPreserveComments(path, bad); err == nil {
					t.Fatal("saved invalid timeout")
				}
				return
			}
			d, err := cfg.Codex.StreamBootstrapDuration()
			expected, _ := time.ParseDuration(v)
			if d != expected || err != nil {
				t.Fatalf("duration=%s err=%v", d, err)
			}
			raw, _ := json.Marshal(cfg.Codex)
			if !strings.Contains(string(raw), `"stream-bootstrap-timeout":`) {
				t.Fatal("capability missing")
			}
			if err = SaveConfigPreserveComments(path, cfg); err != nil {
				t.Fatal(err)
			}
			got, err := LoadConfig(path)
			if err != nil || got.Codex.StreamBootstrapTimeout != v {
				t.Fatalf("round trip failed: %v", err)
			}
		})
	}
}
