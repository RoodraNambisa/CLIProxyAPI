package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"gopkg.in/yaml.v3"
)

func TestAPICredentialIndexIsolatedByClone(t *testing.T) {
	cfg := &Config{CodexKey: []CodexKey{{APIManagement: APIManagement{CredentialID: "id"}, APIKey: "old", BaseURL: "https://example.invalid"}}}
	cfg.IndexAPICredentials()
	copy, err := Clone(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref, ok := copy.APICredentialByID("id")
	if !ok {
		t.Fatal("index lost")
	}
	ref.Value.(*CodexKey).APIKey = "new"
	original, _ := cfg.APICredentialByID("id")
	if original.Value.(*CodexKey).APIKey != "old" {
		t.Fatal("index retained mutable source")
	}
}

func BenchmarkAPICredentialLookup(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		b.Run(fmt.Sprintf("n_%d", n), func(b *testing.B) {
			cfg := &Config{CodexKey: make([]CodexKey, n)}
			for i := range cfg.CodexKey {
				cfg.CodexKey[i].CredentialID = fmt.Sprintf("credential-%d", i)
			}
			cfg.IndexAPICredentials()
			id := cfg.CodexKey[n-1].CredentialID
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, ok := cfg.APICredentialByID(id); !ok {
					b.Fatal("missing credential")
				}
			}
		})
	}
}

func TestManagedCredentialYAMLRetainsExtensionsOnRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	original := "codex-api-key:\n  - credential-id: stable-id\n    api-key: old-key # credential comment\n    base-url: https://old.invalid\n    channel-name: Original\n    future-option: keep-me\n"
	if err := os.WriteFile(path, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.CodexKey[0].APIKey = "new-key"
	cfg.CodexKey[0].BaseURL = "https://new.invalid"
	cfg.CodexKey[0].ChannelName = "New name"
	if err := SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"future-option: keep-me", "# credential comment", "stable-id", "new-key"} {
		if !strings.Contains(string(raw), expected) {
			t.Fatalf("lost %s", expected)
		}
	}
}

func TestChannelKeyCloneIsolationAndRevision(t *testing.T) {
	models := []OpenAICompatibilityModel{{
		Name: "raw", InputModalities: []string{"text", "image"},
		Thinking: &registry.ThinkingSupport{Levels: []string{"low"}, Modes: []string{"fast"}},
	}}
	cfg := &Config{OpenAICompatibility: []OpenAICompatibility{{
		Name: "demo", Priority: 7, APIKeyEntries: []OpenAICompatibilityAPIKey{
			{Priority: new(0), Weight: new(0), Models: &models,
				ServiceTierSettings: ServiceTierSettings{ServiceTierModels: map[string]string{"raw": TierForceStandard}},
				APIManagement: APIManagement{CredentialID: "child", ConnectionPool: &APIConnectionPool{
					Enabled: new(false), MaxIdleConnsPerHost: new(2),
				}}},
			{Models: &[]OpenAICompatibilityModel{}}, {},
		},
	}}}
	cfg.IndexAPICredentials()
	encode := func(v any) string {
		t.Helper()
		raw, err := yaml.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	before := encode(cfg.OpenAICompatibility)
	snapshot, err := Clone(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if encode(snapshot.OpenAICompatibility) != before {
		t.Fatal("clone lost key configuration")
	}
	var batch APIRevisionBatch
	for _, r := range snapshot.APICredentialRefs() {
		if batch.Revision(r) != r.Revision() {
			t.Fatal("incompatible revision")
		}
	}
	target, ok := snapshot.APICredentialByID("child")
	if !ok {
		t.Fatal("cloned key absent from index")
	}
	keys := target.Parent.APIKeyEntries
	if keys[1].Models == nil || keys[2].Models != nil {
		t.Fatal("empty and inherited model selections conflated")
	}
	key := target.Value.(*OpenAICompatibilityAPIKey)
	*key.Weight = 1
	*key.Priority = 8
	key.ServiceTierModels["raw"] = TierForceFast
	*key.ConnectionPool.Enabled = true
	*key.ConnectionPool.MaxIdleConnsPerHost = 10
	model := &(*key.Models)[0]
	model.Name = "other"
	model.InputModalities[0] = "audio"
	model.Thinking.Modes[0] = "other"
	model.Thinking.Levels[0] = "high"
	if encode(cfg.OpenAICompatibility) != before {
		t.Fatal("editing draft changed live key configuration")
	}
}
