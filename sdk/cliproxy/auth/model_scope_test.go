package auth

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexstate"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func TestCodexStateFollowsModelDirectory(t *testing.T) {
	const id, owner, shared = "scope-codex", "same-owner", "shared-model"
	first := NewManagerWithIsolatedModels(nil, nil, nil)
	second := NewManagerWithIsolatedModels(nil, nil, nil)
	left, right := first.CodexState(), second.CodexState()
	defer right.Stop()
	if left.Managed == right.Managed || left.Diagnostic == right.Diagnostic || left.Diagnostic == left.Managed || left.Cookies == right.Cookies {
		t.Fatal("independent directories share mutable state")
	}
	c := codexstate.Credential{ID: id, Owner: owner, Model: shared, Route: shared, Instance: "instance"}
	policy := config.CodexStateOverrideConfig{Enabled: true, Acquisition: "all", MissingPolicy: "hide"}
	for _, m := range []*Manager{first, second} {
		a, err := m.Register(WithSkipPersist(t.Context()), &Auth{ID: id, Provider: "codex", Status: StatusActive})
		if err != nil {
			t.Fatal(err)
		}
		m.ModelDirectory().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: shared}})
		if a.Clone().CodexState() != m.CodexState() {
			t.Fatal("clone lost the credential's State owner")
		}
		m.CodexState().Cookies.Sync(true, map[string]string{id: owner})
	}
	left.Managed.Sync(policy, []codexstate.Credential{c})
	if first.ModelDirectory().ClientModelAvailable(id, shared) || !second.ModelDirectory().ClientModelAvailable(id, shared) {
		t.Fatal("missing State did not gate just the originating credential")
	}
	right.Managed.Sync(policy, []codexstate.Credential{c})
	one, two := left.Cookies.Acquire(id, owner), right.Cookies.Acquire(id, owner)
	if one == nil || two == nil || one == two {
		t.Fatal("cookie stores are not isolated")
	}
	left.Stop()
	if left.Cookies.Acquire(id, owner) != nil || right.Cookies.Acquire(id, owner) != two || second.ModelDirectory().ClientModelAvailable(id, shared) {
		t.Fatal("shutdown retired another manager's cookie or eligibility")
	}
}

func TestCookieProbeAliasUsesOwningDirectory(t *testing.T) {
	const id, source = "scope-probe", "probe-route"
	cfg := config.CodexStateOverrideConfig{Enabled: true, Strategy: "cookie-only", CookieAcquisitionModel: source}
	for _, want := range []string{"probe-left", "probe-right"} {
		m := NewManagerWithIsolatedModels(nil, nil, nil)
		m.ModelDirectory().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: source, UpstreamID: want}})
		for _, state := range []*codexstate.Manager{m.CodexState().Managed, m.CodexState().Diagnostic} {
			probe, _ := state.CookieAcquisition(cfg, codexstate.Credential{ID: id, Model: "business"}, cfg)
			if probe.Model != want {
				t.Errorf("got probe %q, want %q", probe.Model, want)
			}
		}
	}
}
