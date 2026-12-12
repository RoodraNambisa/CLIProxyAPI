package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCodexImageGenerationConfigRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	base := "codex-api-key:\n  - api-key: fixture\n    base-url: https://example.invalid/v1\n    future-field: keep\n"
	if err := os.WriteFile(path, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"true", "false", `"chat"`, `"passthrough"`, "null"} {
		cfg, err := LoadConfig(path)
		if err != nil || len(cfg.CodexKey) != 1 {
			t.Fatalf("load %s: %v", raw, err)
		}
		if err = json.Unmarshal([]byte(`{"disable-image-generation":`+raw+"}"), &cfg.CodexKey[0]); err != nil {
			t.Fatal(err)
		}
		if err = SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		reloaded, err := LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		key := reloaded.CodexKey[0]
		data, _ := json.Marshal(key)
		saved, _ := os.ReadFile(path)
		if !strings.Contains(string(saved), "future-field: keep") {
			t.Fatal("dropped unrelated key")
		}
		if raw == "null" {
			if key.DisableImageGeneration != nil || strings.Contains(string(data), "disable-image-generation") || strings.Contains(string(saved), "disable-image-generation") {
				t.Fatalf("did not clear: %s", data)
			}
		} else if !strings.Contains(string(data), `"disable-image-generation":`+raw) {
			t.Fatalf("lost %s: %s", raw, data)
		}
	}
	for _, raw := range []string{"1", `"sometimes"`, "[]", "{}"} {
		if json.Unmarshal([]byte(`{"disable-image-generation":`+raw+"}"), &CodexKey{}) == nil {
			t.Fatal(raw)
		}
		if err := os.WriteFile(path, []byte(base+"    disable-image-generation: "+raw+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfigOptional(path, true); err == nil || !strings.Contains(err.Error(), "disable-image-generation") {
			t.Fatalf("accepted %q: %v", raw, err)
		}
	}
}

func TestCodexImageGenerationMergedYAMLReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "defaults: &defaults {disable-image-generation: true, alpha-search: true}\ncodex-api-key:\n  - <<: *defaults\n    api-key: fixture\n    base-url: https://example.invalid/v1\n    extension: keep\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil || len(cfg.CodexKey) != 1 || cfg.CodexKey[0].DisableImageGeneration == nil || *cfg.CodexKey[0].DisableImageGeneration != DisableImageGenerationAll {
		t.Fatalf("merge: %v", err)
	}
	for _, mode := range []DisableImageGenerationMode{DisableImageGenerationOff, ""} {
		if mode == "" {
			cfg.CodexKey[0].DisableImageGeneration = nil
		} else {
			cfg.CodexKey[0].DisableImageGeneration = &mode
		}
		if err = SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		reloaded, err := LoadConfig(path)
		if err != nil || len(reloaded.CodexKey) != 1 || !reloaded.CodexKey[0].AlphaSearch {
			t.Fatalf("reload: %v", err)
		}
		val := reloaded.CodexKey[0].DisableImageGeneration
		saved, _ := os.ReadFile(path)
		if !strings.Contains(string(saved), "extension: keep") || (mode == "" && val != nil) || (mode != "" && (val == nil || *val != mode)) {
			t.Fatalf("lost reset or extension: %s", saved)
		}
	}
}

func TestCodexImageGenerationDoesNotLeakToSharedKeyType(t *testing.T) {
	mode := DisableImageGenerationChat
	cfg := Config{XAIKey: []XAIKey{{APIKey: "synthetic", DisableImageGeneration: &mode}}}
	cfg.SanitizeXAIKeys()
	if len(cfg.XAIKey) != 1 || cfg.XAIKey[0].DisableImageGeneration != nil {
		t.Fatal("Codex option leaked to the shared key type")
	}
}
