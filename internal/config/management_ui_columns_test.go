package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDetailColumnsResetOnTypedSave(t *testing.T) {
	for _, sibling := range []string{"", "  credential-traffic: false # keep\n"} {
		for _, method := range []string{"SaveConfigPreserveComments", "SaveConfigChangesFromSnapshot"} {
			t.Run(method+strings.TrimSpace(sibling), func(t *testing.T) {
				p := filepath.Join(t.TempDir(), "local.yaml")
				src := []byte("port: 8317\nmanagement-ui:\n  usage-detail-columns: [timestamp, model]\n" + sibling + "  future: preserve\n")
				if err := os.WriteFile(p, src, 0600); err != nil {
					t.Fatal(err)
				}
				cfg, err := LoadConfig(p)
				if err != nil {
					t.Fatal(err)
				}
				previous := *cfg
				cfg.ManagementUI.UsageDetailColumns = []string{}
				if method == "SaveConfigChangesFromSnapshot" {
					err = SaveConfigChangesFromSnapshot(p, cfg, &previous, src)
				} else {
					err = SaveConfigPreserveComments(p, cfg)
				}
				if err != nil {
					t.Fatal(err)
				}
				reloaded, err := LoadConfig(p)
				if err != nil {
					t.Fatal(err)
				}
				saved, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				if got := reloaded.ManagementUI.UsageDetailColumns; len(got) > 0 {
					t.Errorf("reset to [] returned success but reloaded as %v", got)
				}
				if !strings.Contains(string(saved), "future: preserve") || !strings.Contains(string(saved), sibling) {
					t.Errorf("sibling or future setting lost")
				}
			})
		}
	}
}

func TestDetailColumnsRequireYAMLStrings(t *testing.T) {
	for _, input := range []string{"[true, model]", "[model, null]", "[model, false]", "[model, 4]", "model"} {
		t.Run(input, func(t *testing.T) {
			src := []byte("port: 8317\nmanagement-ui:\n  usage-detail-columns: " + input + "\n")
			cfg, err := ParseConfigBytes(src)
			if err == nil {
				t.Errorf("expected string identifiers, got %q", cfg.ManagementUI.UsageDetailColumns)
			}
		})
	}
}
