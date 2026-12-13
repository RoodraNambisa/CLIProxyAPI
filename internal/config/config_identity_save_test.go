package config_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
)

func TestConfigStartupDuplicateCredentialIdentity(t *testing.T) {
	const tail = "--- # inactive\r\nrequest-retry: not-runtime\r\n"
	for _, provider := range []string{"gemini-api-key", "interactions-api-key"} {
		t.Run(provider, func(t *testing.T) {
			source := []byte(provider + ":\n" +
				"  - api-key: ' fixture-a '\n    base-url: https://one.invalid\n    priority: 3\n" +
				"  - api-key: fixture-a\n    base-url: https://one.invalid\n    priority: 4\n    future-option: keep\n" +
				"  - api-key: fixture-a\n    base-url: https://two.invalid\n    credential-id: account-a\n" +
				"  - api-key: fixture-a\n    base-url: https://two.invalid\n    credential-id: account-b\n" + tail)
			path := filepath.Join(t.TempDir(), "settings.yaml")
			if err := os.WriteFile(path, source, 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.LoadConfig(path)
			if err != nil || len(cfg.APICredentialRefs()) != 3 {
				t.Fatalf("unexpected initial credential count: %v", err)
			}
			if changed, err := synthesizer.PrepareManagedCredentials(cfg); err != nil || !changed {
				t.Fatalf("prepare identities: %v", err)
			}
			saved, err := config.SaveManagedCredentialsFromSnapshot(path, cfg, source)
			if err != nil || !bytes.HasSuffix(saved, []byte(tail)) || !bytes.Contains(saved, []byte("future-option: keep")) ||
				bytes.Count(saved, []byte("credential-id:")) != 3 || cfg.MigratedSourceETag() != config.SourceETag(saved) {
				t.Fatalf("identity migration lost an account or an inactive entry: %v", err)
			}
			reloaded, err := config.LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if changed, err := synthesizer.PrepareManagedCredentials(reloaded); err != nil || changed {
				t.Fatalf("unstable second startup: %v", err)
			}
			refs := reloaded.APICredentialRefs()
			if len(refs) != 3 || refs[0].Management.CredentialID != cfg.APICredentialRefs()[0].Management.CredentialID ||
				refs[1].Management.CredentialID != "account-a" || refs[2].Management.CredentialID != "account-b" {
				t.Fatal("credential identity drifted after reload")
			}
			if entry := refs[0].Value.(*config.GeminiKey); entry.Priority != 3 || entry.APIKey != "fixture-a" || entry.BaseURL != "https://one.invalid" {
				t.Fatal("identity attached to a different credential")
			}
		})
	}
}
