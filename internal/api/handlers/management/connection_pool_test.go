package management

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialedit"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
)

func TestAPIConnectionPoolConfigAndPatch(t *testing.T) {
	path := writeTestConfigFile(t)
	if err := os.WriteFile(path, []byte(`openai-compatibility:
  - name: example
    base-url: https://fixture.invalid
    connection-pool: {idle-conn-timeout: 12s}
    api-key-entries:
      - api-key: child-a
      - api-key: child-b
        connection-pool: {enabled: false}
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := synthesizer.PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	check := func(want string) {
		t.Helper()
		if err := config.SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		cfg, err = config.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		auths, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{Config: cfg, Now: time.Now(), IDGenerator: synthesizer.NewStableIDGenerator()})
		if err != nil || len(auths) != 2 {
			t.Fatalf("credentials: %d %v", len(auths), err)
		}
		if auths[0].Attributes[config.APIConnectionPoolAttribute] != "2:12000000000" || auths[1].Attributes[config.APIConnectionPoolAttribute] != want {
			t.Fatalf("pool overrides lost: %q", auths[1].Attributes[config.APIConnectionPoolAttribute])
		}
	}
	check("0:0")
	patch := func(raw string) {
		t.Helper()
		if err := credentialedit.ApplyFields(cfg.APICredentialRefs()[2], map[string]json.RawMessage{"connection-pool": json.RawMessage(raw)}); err != nil {
			t.Fatal(err)
		}
	}
	patch("{}")
	check("2:300000000000")
	patch(`{"max-idle-conns-per-host":0}`)
	check("0:0")
	patch("null")
	check("2:12000000000")
	for _, invalid := range []string{`{"idle-conn-timeout":"2h"}`, `{"max-idle-conns-per-host":101}`, `{"idle-conn-timeout":"oops"}`} {
		patch(invalid)
		if cfg.ValidateAPICredentials() == nil {
			t.Fatalf("accepted %q", invalid)
		}
	}
}
