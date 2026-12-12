package cliproxy

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	x "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestMetaServiceManagedKeys(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/v1/responses" || r.Header.Get("Authorization") != "Bearer test-key" || r.Header.Get("X-Test") != "managed" || gjson.GetBytes(raw, "model").String() != "muse-spark-1.3" {
			t.Error("incorrect request")
		}
		_, _ = io.WriteString(w, "data: "+`{"type":"response.output_item.done","output_index":0,"item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"verified"}]}}`+"\n\ndata: "+`{"type":"response.done","response":{"id":"r1","status":"completed","output":[],"usage":{"input_tokens":5,"output_tokens":1,"total_tokens":6}}}`+"\n\n")
	}))
	defer upstream.Close()
	input := fmt.Sprintf(`meta-api-key:
  - api-key: test-key
    base-url: %s/v1
    proxy-url: direct
    headers: {X-Test: managed}
    models:
      - {name: muse-spark-1.3, alias: test-meta-alias}
  - api-key: inactive
    disabled: true
`, upstream.URL)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = synthesizer.PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	accounts, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{Config: cfg, Now: time.Now(), IDGenerator: synthesizer.NewStableIDGenerator()})
	if err != nil || len(accounts) != 2 {
		t.Fatalf("accounts %d: %v", len(accounts), err)
	}
	if !accounts[1].Disabled || accounts[0].ProxyURL != "direct" || accounts[0].Attributes["config_id"] == "" {
		t.Fatal("lost management fields")
	}
	m := coreauth.NewManager(nil, nil, nil)
	m.SetConfig(cfg)
	s := &Service{coreManager: m, cfg: cfg}
	for _, a := range accounts {
		installed, errRegister := m.Register(t.Context(), a)
		if errRegister != nil {
			t.Fatal(errRegister)
		}
		s.refreshModelRegistrationForAuth(installed)
		defer GlobalModelRegistry().UnregisterClient(a.ID)
	}
	if GlobalModelRegistry().ClientSupportsModel(accounts[1].ID, "muse-spark-1.3") {
		t.Fatal("disabled entry registered")
	}
	resp, err := m.Execute(t.Context(), []string{"meta"}, x.Request{Model: "test-meta-alias", Payload: []byte(`{"input":"test"}`)}, x.Options{SourceFormat: translator.FormatOpenAIResponse})
	if err != nil || gjson.GetBytes(resp.Payload, "output.0.content.0.text").String() != "verified" || gjson.GetBytes(resp.Payload, "usage.total_tokens").Int() != 6 {
		t.Fatalf("response: %s %v", resp.Payload, err)
	}
	cfg.MetaKey[0].APIKey = "dca:fixture"
	if cfg.ValidateMetaKeys() == nil {
		t.Fatal("accepted device token as API key")
	}
}
