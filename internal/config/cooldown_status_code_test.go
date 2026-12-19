package config

import (
	"encoding/json"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestCooldownStatusCode(t *testing.T) {
	if (*SDKConfig)(nil).EffectiveCooldownStatusCode() != 429 {
		t.Fatal("nil SDK configuration should use 429")
	}
	for _, tc := range []struct {
		code, want int
		valid      bool
	}{{-1, 429, false}, {0, 429, true}, {399, 429, false}, {400, 400, true}, {429, 429, true}, {529, 529, true}, {599, 599, true}, {600, 429, false}} {
		cfg := SDKConfig{CooldownStatusCode: tc.code}
		if err := ValidateCooldownStatusCode(tc.code); (err == nil) != tc.valid {
			t.Errorf("ValidateCooldownStatusCode(%d) = %v", tc.code, err)
		}
		if got := cfg.EffectiveCooldownStatusCode(); got != tc.want {
			t.Errorf("configured %d: got %d, want %d", tc.code, got, tc.want)
		}
	}
}

func TestCooldownStatusCodeSDKFieldIsDerived(t *testing.T) {
	cfg := SDKConfig{CooldownStatusCode: 529}
	for _, encode := range []func(any) ([]byte, error){yaml.Marshal, json.Marshal} {
		data, err := encode(cfg)
		if err != nil || strings.Contains(string(data), "cooldown-status-code") {
			t.Fatalf("derived SDK policy must not create a top-level setting: %v", err)
		}
	}
}
