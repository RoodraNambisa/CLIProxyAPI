package credentialedit

import (
	"encoding/json"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestChannelKeyPatchPreservesOmittedFieldsAcrossReorder(t *testing.T) {
	keys := []config.OpenAICompatibilityAPIKey{
		{APIManagement: config.APIManagement{CredentialID: "a", ChannelName: "first", ModelsMode: "selected", RuntimeID: "runtime", CredentialIndex: "0123456789abcdef"}, APIKey: "example-a", Disabled: true, Weight: new(9), Priority: new(4), Models: &[]config.OpenAICompatibilityModel{{Name: "one"}}, ProxyURL: "http://example.invalid"},
		{APIManagement: config.APIManagement{CredentialID: "b", ChannelName: "last"}, APIKey: "example-b", Disabled: true, Weight: new(3), Priority: new(0), ProxyURL: "http://example.invalid"},
	}
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{APIKeyEntries: keys}}}
	parent := cfg.APICredentialRefs()[0]
	raw := json.RawMessage(`[
 {"credential-id":"b","disabled":false,"priority":null,"weight":null,"proxy-url":""},
 {"credential-id":"a","credential-runtime-id":"wrong","credential-index":"wrong","api-key":"","priority":0}
 ]`)
	if err := ApplyFields(parent, map[string]json.RawMessage{"api-key-entries": raw}); err != nil {
		t.Fatal(err)
	}
	b, a := parent.Parent.APIKeyEntries[0], parent.Parent.APIKeyEntries[1]
	if !a.Disabled || a.APIKey != "example-a" || a.RuntimeID != "runtime" || a.CredentialIndex != "0123456789abcdef" || a.Weight == nil || *a.Weight != 9 || a.Priority == nil || *a.Priority != 0 || a.ChannelName != "first" || a.Models == nil || len(*a.Models) != 1 || a.ModelsMode != "selected" || a.ProxyURL == "" {
		t.Error("a partial edit dropped settings on the retained key")
	}
	if b.ChannelName != "last" || b.Disabled || b.Weight != nil || b.Priority != nil || b.ProxyURL != "" || b.APIKey != "example-b" {
		t.Error("reset and omitted values were conflated")
	}
}

func TestChannelKeyPatchRejectsDuplicateIdentitiesWithoutPartialWrite(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{APIKeyEntries: []config.OpenAICompatibilityAPIKey{{APIManagement: config.APIManagement{CredentialID: "a"}, APIKey: "example-a", Disabled: true}}}}}
	parent := cfg.APICredentialRefs()[0]
	err := ApplyFields(parent, map[string]json.RawMessage{"api-key-entries": json.RawMessage(`[{"credential-id":"a","disabled":false},{"credential-id":"a"}]`)})
	if err == nil || len(parent.Parent.APIKeyEntries) != 1 || !parent.Parent.APIKeyEntries[0].Disabled {
		t.Fatal("duplicated key changed the candidate")
	}
}
