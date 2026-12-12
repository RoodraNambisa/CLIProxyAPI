package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServiceTierPolicyRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.yaml")
	data := `routing:
  service-tier-policy: default-fast
  priority-overrides:
    - priority: -5
      service-tier-policy: force-fast
      future-option: unchanged
codex-api-key:
  - api-key: local-codex
    base-url: https://example.invalid/v1
    service-tier-policy: force-standard
    service-tier-models:
      m: force-fast
      other: allow-client # retained
openai-compatibility:
  - name: test
    base-url: https://example.invalid/v1
    service-tier-policy: allow-client
    api-key-entries:
      - api-key: local-key
        service-tier-models:
          m: default-fast
          other: force-standard
`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Routing.PriorityOverrides[0].ServiceTierPolicy != TierForceFast || cfg.Routing.ServiceTierPolicy != TierDefaultFast || cfg.CodexKey[0].ServiceTierPolicy != TierForceStandard || cfg.OpenAICompatibility[0].APIKeyEntries[0].ServiceTierModels["m"] != TierDefaultFast {
		t.Fatal("incomplete load")
	}
	cfg.Routing.PriorityOverrides[0].ServiceTierPolicy = ""
	cfg.Routing.ServiceTierPolicy = ""
	cfg.CodexKey[0].ServiceTierPolicy = ""
	delete(cfg.CodexKey[0].ServiceTierModels, "m")
	delete(cfg.OpenAICompatibility[0].APIKeyEntries[0].ServiceTierModels, "m")
	if err := SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	blob, _ := os.ReadFile(path)
	if !strings.Contains(string(blob), "# retained") || !strings.Contains(string(blob), "future-option: unchanged") {
		t.Fatalf("lost metadata: %s", blob)
	}
	cfg, err = LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Routing.ServiceTierPolicy != "" || cfg.Routing.PriorityOverrides[0].ServiceTierPolicy != "" || cfg.CodexKey[0].ServiceTierPolicy != "" || len(cfg.CodexKey[0].ServiceTierModels) != 1 || len(cfg.OpenAICompatibility[0].APIKeyEntries[0].ServiceTierModels) != 1 || cfg.OpenAICompatibility[0].ServiceTierPolicy != TierAllowClient {
		t.Fatalf("stale override: %s", blob)
	}
	for _, invalid := range []string{"routing:\n  service-tier-policy: unknown", "routing:\n  priority-overrides:\n    - priority: 0\n      service-tier-policy: true", "codex-api-key:\n  - service-tier-models: {'*': force-fast}", "openai-compatibility:\n  - api-key-entries:\n      - service-tier-models: {m: unknown}"} {
		if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(path); err == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
}
