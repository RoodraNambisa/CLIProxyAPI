package auth

import (
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestAttemptKeepsOAuthModelRoute(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	set := func(name string) {
		m.SetOAuthModelAlias(map[string][]config.OAuthModelAlias{"claude": {{Name: name, Alias: "shared"}}})
	}
	set("before")
	a := &Auth{ID: "fixture", Provider: "claude"}
	models, _, alias, plan := m.modelResolver().preparedExecutionModelsWithAlias(a, "shared", core.Options{})
	if len(models) != 1 || models[0] != "before" || alias.UpstreamModel != "before" {
		t.Fatal("initial route")
	}
	set("after")
	if got := m.modelResolver(plan).executionModelCandidates(a, "shared"); len(got) != 1 || got[0] != "before" {
		t.Errorf("old attempt model changed to %v", got)
	}
	if got := m.modelResolver(plan).resolveExecutionAliasResult(a, "shared"); got.UpstreamModel != "before" {
		t.Errorf("old response metadata uses %q", got.UpstreamModel)
	}
	if got := m.modelResolver().executionModelCandidates(a, "shared"); len(got) != 1 || got[0] != "after" {
		t.Fatalf("new attempt missed update: %v", got)
	}
}

func TestModelResolverServiceUpdatePublishesBothTables(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	cfg := func(name string) *config.Config {
		c := modelRoutingFixture(name)
		c.OAuthModelAlias = map[string][]config.OAuthModelAlias{"claude": {{Name: name, Alias: "shared"}}}
		return c
	}
	low, high := cfg("low"), cfg("high")
	m.ApplyServiceConfig(low, nil)
	a := &Auth{ID: "fixture", Provider: "claude"}
	first := m.modelResolver()
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			m.ApplyServiceConfig(high, nil)
			m.ApplyServiceConfig(low, nil)
		}
	})
	for range 4 {
		wg.Go(func() {
			for range 400 {
				view := m.modelResolver()
				name := view.snapshot.config.CodexKey[0].Models[0].Name
				if got := view.resolveExecutionAliasResult(a, "shared"); got.UpstreamModel != name {
					t.Errorf("incoherent projection %q vs %q", got.UpstreamModel, name)
					return
				}
			}
		})
	}
	wg.Wait()
	m.ApplyServiceConfig(high, nil)
	if got := first.stateModelForExecution(a, "shared", "low", false); got != "low" {
		t.Fatalf("stale result attributed to %q", got)
	}
	m.SetConfig(low)
	if got := m.PreviewUpstreamModel(a, "shared"); got != "high" {
		t.Fatalf("SDK config overwrote explicit aliases %q", got)
	}
	m.ApplyServiceConfig(&config.Config{}, nil)
	if got := m.PreviewUpstreamModel(a, "shared"); got != "shared" {
		t.Fatal("service alias was not cleared")
	}
}
