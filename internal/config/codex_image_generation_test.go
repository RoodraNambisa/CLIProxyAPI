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
