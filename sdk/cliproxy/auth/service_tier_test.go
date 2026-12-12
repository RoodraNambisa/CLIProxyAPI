package auth

import (
	"fmt"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestServiceTierPolicySnapshotAndRetry(t *testing.T) {
	cfg := &config.Config{}
	cfg.Routing.ServiceTierPolicy = "default-fast"
	cfg.Routing.PriorityOverrides = []config.RoutingPriorityOverride{{Priority: 0, ServiceTierPolicy: "force-fast"}, {Priority: -5, ServiceTierPolicy: "force-standard"}}
	cfg.OpenAICompatibility = []config.OpenAICompatibility{{
		ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "force-standard", ServiceTierModels: map[string]string{"m": "allow-client"}},
		APIKeyEntries: []config.OpenAICompatibilityAPIKey{
			{APIManagement: config.APIManagement{CredentialID: "A"}, ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "force-fast", ServiceTierModels: map[string]string{"m": "default-fast"}}},
			{APIManagement: config.APIManagement{CredentialID: "B"}},
		},
	}}
	mgr := NewManager(nil, nil, nil)
	mgr.SetConfig(cfg)
	ctx := mgr.WithRoutingPolicySnapshot(t.Context())
	cfg.OpenAICompatibility[0].APIKeyEntries[0].ServiceTierModels["m"] = "force-standard"
	mgr.SetConfig(cfg)
	for _, tt := range []struct{ id, priority, model, policy, source string }{
		{"A", "-5", "m", "default-fast", "model"}, {"A", "-5", "other", "force-fast", "credential"},
		{"B", "0", "m", "allow-client", "channel-model"}, {"B", "0", "other", "force-standard", "channel"},
		{"C", "-5", "m", "force-standard", "priority"}, {"C", "", "m", "force-fast", "priority"}, {"D", "5", "m", "default-fast", "global"},
	} {
		a := &Auth{Attributes: map[string]string{"config_id": tt.id, "priority": tt.priority}}
		got, src := ResolveServiceTierPolicy(ctx, cfg, a, tt.model)
		if got != tt.policy || src != tt.source {
			t.Errorf("%+v: got %q %q", tt, got, src)
		}
	}
	if v, _ := ResolveServiceTierPolicy(mgr.WithRoutingPolicySnapshot(t.Context()), cfg, &Auth{Attributes: map[string]string{"config_id": "A"}}, "m"); v != "force-standard" {
		t.Errorf("new request used %q", v)
	}
	oauth := &Auth{Provider: "codex", Metadata: map[string]any{TierPolicyField: "allow-client", TierModelsField: map[string]any{"m": "force-standard"}}}
	refreshed := &Auth{Provider: "codex"}
	carryForwardCodexAdminSettings(oauth, refreshed)
	if v, src := ResolveServiceTierPolicy(ctx, cfg, refreshed, "m"); v != "force-standard" || src != "model" {
		t.Errorf("refresh lost policy: %s %s", v, src)
	}
	delete(oauth.Metadata, TierModelsField)
	carryForwardCodexAdminSettings(oauth, refreshed)
	if v, src := ResolveServiceTierPolicy(ctx, cfg, refreshed, "m"); v != "allow-client" || src != "credential" {
		t.Errorf("stale policy: %s %s", v, src)
	}
}

func BenchmarkServiceTierPolicyLookup(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			cfg := &config.Config{}
			cfg.CodexKey = make([]config.CodexKey, n)
			for i := range cfg.CodexKey {
				cfg.CodexKey[i].CredentialID = fmt.Sprint(i)
				cfg.CodexKey[i].ServiceTierPolicy = config.TierForceStandard
			}
			cfg.CodexKey[n-1].ServiceTierModels = map[string]string{"m": config.TierForceFast}
			mgr := NewManager(nil, nil, nil)
			mgr.SetConfig(cfg)
			ctx := mgr.WithRoutingPolicySnapshot(b.Context())
			a := &Auth{Attributes: map[string]string{"config_id": cfg.CodexKey[n-1].CredentialID}}
			b.ReportAllocs()
			for b.Loop() {
				if v, _ := ResolveServiceTierPolicy(ctx, cfg, a, "m"); v != config.TierForceFast {
					b.Fatal(v)
				}
			}
		})
	}
}
