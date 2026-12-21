package cliproxy

import (
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestBeforeStartPublishesEffectiveRouting(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		original, after, custom, want bool
	}{
		{"enable", false, true, false, true},
		{"disable", true, false, false, false},
		{"host-owned", false, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{Routing: config.RoutingConfig{Strategy: "fill-first", SessionAffinity: tc.original}}
			builder := NewBuilder().WithConfig(cfg).WithConfigPath(filepath.Join(t.TempDir(), "config.yaml")).WithHooks(Hooks{
				OnBeforeStart: func(c *config.Config) {
					c.Routing.SessionAffinity = tc.after
					c.ChatGPTWeb.Import.ValidateModelsAfterUpload = new(tc.after)
				},
			})
			if tc.custom {
				builder.WithCoreAuthManager(coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil))
			}
			service, err := builder.Build()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(service.coreManager.StopAutoRefresh)
			t.Cleanup(service.proxyPoolManager.Stop)
			t.Cleanup(func() { _ = service.coreManager.CloseFillOrder() })
			if err := service.applyBeforeStartConfig(); err != nil {
				t.Fatal(err)
			}
			if service.chatGPTWebImportModelsEnabled.Load() != tc.after {
				t.Fatal("account import validation used the configuration from before the hook")
			}
			if _, enabled := service.coreManager.SessionBindings(""); enabled != tc.want {
				t.Fatalf("effective affinity = %t, want %t", enabled, tc.want)
			}
		})
	}
}
