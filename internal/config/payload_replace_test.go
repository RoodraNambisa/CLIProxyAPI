package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestPayloadReplaceLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cfg.yaml")
	raw := `# preserve
payload:
  future: keep
  replace:
    - models: [{name: '*', protocol: codex, from-protocol: responses}]
      target: {role: user, all: true}
      replacements:
        - "prefix": ""
        - pattern: '[invalid'
          replacement: "skip"
        - pattern: '([0-9]+)'
          replacement: 'id-$1'
`
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Payload.Replace) != 1 || len(cfg.Payload.Replace[0].Replacements) != 2 {
		t.Fatal("invalid pattern affected adjacent entries")
	}
	snapshot, err := Clone(cfg)
	if err != nil {
		t.Fatal(err)
	}
	steps := snapshot.Payload.Replace[0].Steps()
	if steps[1].pattern == nil || steps[1].Apply(steps[0].Apply("prefix32")) != "id-32" {
		t.Fatal("uncompiled snapshot")
	}
	rule := &cfg.Payload.Replace[0]
	rule.Models[0].FromProtocol = ""
	rule.Target = PayloadReplaceTarget{Paths: []string{"metadata.text"}}
	rule.Replacements = []PayloadReplacement{{"pattern": "text", "replacement": ""}}
	for i := range 2 {
		if err = SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadConfig(path)
		saved, _ := os.ReadFile(path)
		if err != nil || !strings.Contains(string(saved), "future: keep") || !strings.Contains(string(saved), "# preserve") || len(loaded.Payload.Replace) != 1 || len(loaded.Payload.Replace[0].Replacements) != 1 || loaded.Payload.Replace[0].Models[0].FromProtocol != "" {
			t.Fatalf("%v %s", err, saved)
		}
		if i == 0 && loaded.Payload.Replace[0].Steps()[0].Apply("text") != "" {
			t.Fatal("empty regex replacement lost")
		}
		if i == 1 && loaded.Payload.Replace[0].Steps()[0].Apply("drop") != "" {
			t.Fatal("empty literal replacement lost")
		}
		rule.Target = PayloadReplaceTarget{Role: "developer", Positions: []int{1}}
		rule.Replacements = []PayloadReplacement{{"drop": ""}}
	}
	if snapshot.Payload.Replace[0].Steps()[1].Apply("7") != "id-7" {
		t.Fatal("live snapshot mutated")
	}
}

func TestPayloadReplaceValidation(t *testing.T) {
	for _, tc := range []string{`{role: assistant, all: true}`, `{role: user, positions: [0]}`, `{role: system, positions: [1.5]}`, `{role: user, positions: ["1"]}`, `{role: user, all: true, positions: [1]}`, `{paths: [false]}`, `{paths: [""]}`, `{paths: [a], role: user}`, `{paths: []}`} {
		var rule PayloadReplaceRule
		if err := yaml.Unmarshal([]byte("target: "+tc+"\nreplacements: [{x: y}]\n"), &rule); err == nil && rule.Validate() == nil {
			t.Error(tc)
		}
	}
	for _, tc := range []string{`{"x":1}`, `{"x":"y","other":"a"}`, `{"pattern":"a","replacement":null}`, `{"x":true}`} {
		var step PayloadReplacement
		if json.Unmarshal([]byte(tc), &step) == nil || yaml.Unmarshal([]byte(tc), &step) == nil {
			t.Error(tc)
		}
	}
}
