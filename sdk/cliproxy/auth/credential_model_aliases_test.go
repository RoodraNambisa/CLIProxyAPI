package auth

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestOAuthCredentialAliasResolutionAndIndex(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetOAuthModelAlias(map[string][]config.OAuthModelAlias{"codex": {{Name: "global", Alias: "public"}, {Name: "shared", Alias: "other"}}})
	a := &Auth{ID: "fixture", Provider: "codex", Metadata: map[string]any{"type": "codex", "model-aliases": []any{
		map[string]any{"name": " local ", "alias": "PUBLIC", "force-mapping": true},
		map[string]any{"name": "another", "alias": "limited"},
	}}}
	if err := ApplyFileAuthProjection(a, FileAuthProjectionOptions{}); err != nil {
		t.Fatal(err)
	}
	installed, err := m.Register(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := installed.Metadata["model-aliases"]; ok || installed.Attributes["model_aliases"] == "" {
		t.Fatal("legacy mapping was not normalized")
	}
	got := m.modelResolver().applyOAuthModelAliasWithResult(installed, "public(high)")
	if got.UpstreamModel != "local(high)" || !got.ForceMapping || got.OriginalAlias != "PUBLIC" {
		t.Fatalf("local alias: %+v", got)
	}
	if m.modelResolver().applyOAuthModelAlias(installed, "other") != "shared" || m.modelResolver().applyOAuthModelAlias(&Auth{Provider: "codex"}, "public") != "global" {
		t.Fatal("other credentials or aliases changed")
	}
	if !m.routeAwareSelectionRequiredForProviders([]string{"codex"}, "limited(high)", nil) {
		t.Fatal("unprefixed local alias did not activate route-aware selection")
	}
	copy := installed.Clone()
	copy.SetCredentialModelAliases(nil)
	next, ok, err := m.UpdateIfCurrent(t.Context(), installed, copy)
	if err != nil || !ok || m.modelResolver().applyOAuthModelAlias(next, "public") != "global" || m.routeAwareSelectionRequiredForProviders([]string{"codex"}, "limited", nil) {
		t.Fatalf("stale local index %v %v", ok, err)
	}
	if m.modelResolver().applyOAuthModelAlias(installed, "limited") != "another" {
		t.Fatal("in-flight snapshot changed")
	}
	apiKey := &Auth{Provider: "codex", Attributes: map[string]string{"api_key": "fixture"}, Metadata: installed.Metadata}
	if err := PrepareCredentialAliases(apiKey); err != nil || len(apiKey.CredentialModelAliases()) != 0 || m.modelResolver().applyOAuthModelAlias(apiKey, "limited") != "limited" {
		t.Fatal("OAuth alias applied to API key")
	}
}

func TestOAuthCredentialAliasesPreserveRefreshAndClear(t *testing.T) {
	a := &Auth{Provider: "codex"}
	a.SetCredentialModelAliases([]config.OAuthModelAlias{{Name: "source", Alias: "friendly"}})
	updated := &Auth{Provider: "codex", Metadata: map[string]any{}}
	carryCredentialAliases(a, updated)
	if len(updated.CredentialModelAliases()) != 1 {
		t.Fatal("refresh lost local mapping")
	}
	updated.Metadata["model_aliases"] = nil
	updated.Metadata["model-aliases"] = []config.OAuthModelAlias{{Name: "source", Alias: "stale"}}
	if err := PrepareCredentialAliases(updated); err != nil || updated.credentialAliases != nil || updated.Attributes["model_aliases"] != "" {
		t.Fatal("null did not clear both spellings")
	}
}

func TestOAuthCredentialAliasTransportKeys(t *testing.T) {
	for _, provider := range []string{"devin", "meta"} {
		for _, kind := range []string{"apikey", "api_key", "", "oauth"} {
			a := &Auth{Provider: provider, Attributes: map[string]string{"api_key": "fixture", "auth_kind": kind}}
			if SupportsOAuthModelAliases(a) != (kind == "oauth") {
				t.Fatalf("unexpected eligibility for %q %q", provider, kind)
			}
			a.Attributes["config_id"] = "managed"
			if SupportsOAuthModelAliases(a) {
				t.Fatal("managed API key accepted")
			}
		}
	}
}
