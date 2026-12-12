package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestUsageCorrelationIDMode(t *testing.T) {
	for _, tc := range []struct{ yaml, want string }{
		{"port: 1122", "masked"}, {"usage-correlation-id-mode: raw", "raw"}, {"usage-correlation-id-mode: off", "off"}, {"usage-correlation-id-mode: invalid", ""},
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(tc.yaml), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(path)
		if tc.want == "" {
			if err == nil {
				t.Fatal("invalid mode accepted")
			}
			continue
		}
		if err != nil || cfg.UsageCorrelationIDMode != tc.want {
			t.Fatalf("%s: %v", tc.yaml, err)
		}
	}
}
