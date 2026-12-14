package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestManagementUICredentialUsageCostRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	const original = "port: 8317\nmanagement-ui:\n  credential-traffic: false # hidden\n  future: keep\n"
	if err := os.WriteFile(path, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ManagementUI.CredentialUsageCost != nil {
		t.Fatal("legacy configuration must leave credential costs disabled and unset")
	}
	for _, enabled := range []bool{true, false} {
		cfg.ManagementUI.CredentialUsageCost = &enabled
		if err := SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		reloaded, err := LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := reloaded.ManagementUI.CredentialUsageCost; got == nil || *got != enabled {
			t.Fatalf("credential-usage-cost did not preserve explicit %t", enabled)
		}
		cfg = reloaded
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"credential-usage-cost: false", "credential-traffic: false # hidden", "future: keep"} {
		if !strings.Contains(string(saved), want) {
			t.Errorf("missing %q in %s", want, saved)
		}
	}
}
