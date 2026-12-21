package management

import (
	"encoding/json"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialedit"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestVertexArgumentSettings(t *testing.T) {
	fields, err := decodeAuthFileFieldValues([]byte(`{"stream_function_call_arguments":true}`))
	a := &auth.Auth{Provider: "vertex", Metadata: map[string]any{}, Attributes: map[string]string{}}
	if err != nil || !fields.hasFields() || validateBatchAuthFileFields(a, fields) != nil {
		t.Fatalf("field rejected %v", err)
	}
	(credentialFiles{}).applyAuthFileFieldValues(a, fields)
	if a.Metadata["stream_function_call_arguments"] != true || validateBatchAuthFileFields(&auth.Auth{Provider: "claude"}, fields) == nil {
		t.Fatal("bad service account scope")
	}
	cfg := &config.Config{VertexCompatAPIKey: []config.VertexCompatKey{{APIKey: "fixture", BaseURL: "https://vertex.invalid"}}}
	if err := credentialedit.ApplyFields(cfg.APICredentialRefs()[0], map[string]json.RawMessage{"stream-function-call-arguments": json.RawMessage("true")}); err != nil {
		t.Fatal(err)
	}
	auths, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{Config: cfg, IDGenerator: synthesizer.NewStableIDGenerator()})
	if err != nil || len(auths) != 1 || auths[0].Attributes["stream_function_call_arguments"] != "true" {
		t.Fatalf("key projection failed %v", err)
	}
}
