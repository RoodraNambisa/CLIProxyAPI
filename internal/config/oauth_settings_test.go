package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOAuthSettingsConfigAndPriority(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := `# fixture
oauth-model-alias:
  codex:
    - name: source
      alias: public
oauth-settings:
  ' CODEX ':
    - name: source
      max-context-length: 100
    - name: public
      max-context-length: 200
    - name: ' source '
      max-context-length: 300
    - name: source
      alias: coding
      max-context-length: 400
`
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	settings := cfg.OAuthSettings["codex"]
	if len(settings) != 3 || settings[0].Name != "public" || ResolveOAuthModelSetting(settings, "public", "source").MaxContextLength != 300 || ResolveOAuthModelSetting(settings, "CODING", "source").MaxContextLength != 400 || ResolveOAuthModelSetting(settings, "unknown") != nil {
		t.Fatalf("invalid settings %+v", settings)
	}
	cloned, err := Clone(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cloned.OAuthSettings["codex"][1].MaxContextLength = 500
	if err := SaveConfigPreserveComments(path, cloned); err != nil {
		t.Fatal(err)
	}
	reloaded, err := LoadConfig(path)
	if err != nil || len(reloaded.OAuthModelAlias["codex"]) != 1 || reloaded.OAuthSettings["codex"][1].MaxContextLength != 500 || settings[1].MaxContextLength != 300 {
		t.Fatalf("bad reload: %v", err)
	}
	reloaded.OAuthSettings = nil
	if err := SaveConfigPreserveComments(path, reloaded); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	if strings.Contains(string(data), "oauth-settings:") || !strings.Contains(string(data), "# fixture") {
		t.Fatal("removal or comment preservation failed")
	}
}

func TestOAuthSettingsRejectInvalidContext(t *testing.T) {
	for _, value := range []string{"-1", "2147483648", "3.5", "true", `"1024"`} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte("oauth-settings:\n  codex:\n    - name: fixture\n      max-context-length: "+value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfigOptional(path, true); err == nil {
			t.Fatalf("accepted %s", value)
		}
	}
}
