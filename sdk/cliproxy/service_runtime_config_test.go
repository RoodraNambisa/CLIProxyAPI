package cliproxy

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestApplyRuntimeConfigPreservesStartupFieldsAndDeduplicates(t *testing.T) {
	service := &Service{cfg: &config.Config{
		Host:         "127.0.0.1",
		Port:         8317,
		AuthDir:      "/runtime/auths",
		RequestRetry: 1,
		RemoteManagement: config.RemoteManagement{
			AccessPath: "runtime-path",
		},
	}}
	requested := &config.Config{
		Host:         "0.0.0.0",
		Port:         9000,
		AuthDir:      "/next/auths",
		RequestRetry: 4,
		RemoteManagement: config.RemoteManagement{
			AccessPath: "next-path",
		},
	}

	result, errApply := service.ApplyRuntimeConfig(t.Context(), requested)
	if errApply != nil {
		t.Fatalf("ApplyRuntimeConfig() error = %v", errApply)
	}
	if !result.Applied || !result.RestartRequired {
		t.Fatalf("ApplyRuntimeConfig() result = %#v", result)
	}
	if got := service.currentConfig(); got.Host != "127.0.0.1" || got.Port != 8317 || got.AuthDir != "/runtime/auths" || got.RequestRetry != 4 || got.RemoteManagement.AccessPath != "runtime-path" {
		t.Fatalf("runtime config = %#v", got)
	}
	if !slices.Contains(result.RestartFields, "remote-management.access-path") {
		t.Fatalf("restart fields = %v, want remote-management.access-path", result.RestartFields)
	}

	second, errSecond := service.ApplyRuntimeConfig(t.Context(), requested)
	if errSecond != nil {
		t.Fatalf("second ApplyRuntimeConfig() error = %v", errSecond)
	}
	if !second.Applied || !second.Deduplicated || !second.RestartRequired {
		t.Fatalf("second ApplyRuntimeConfig() result = %#v", second)
	}

	requested.RemoteManagement.AllowRemote = true
	third, errThird := service.ApplyRuntimeConfig(t.Context(), requested)
	if errThird != nil {
		t.Fatalf("third ApplyRuntimeConfig() error = %v", errThird)
	}
	if !third.Applied || third.Deduplicated {
		t.Fatalf("remote-management update was incorrectly deduplicated: %#v", third)
	}
	if !service.currentConfig().RemoteManagement.AllowRemote {
		t.Fatal("remote-management update was not applied")
	}
}

func TestApplyRuntimeConfigRestoresFailedCredentialSync(t *testing.T) {
	for _, failRollback := range []bool{false, true} {
		name := "rollback"
		if failRollback {
			name = "retry after interrupted rollback"
		}
		t.Run(name, func(t *testing.T) {
			before := &config.Config{RequestRetry: 1}
			before.APIKeys = []string{"original"}
			next := &config.Config{RequestRetry: 9, CodexKey: []config.CodexKey{{APIKey: "sample", BaseURL: "https://example.invalid"}}}
			next.APIKeys = []string{"next"}
			var observed *config.Config
			calls := 0
			unavailable := errors.New("dispatch unavailable")
			service := &Service{cfg: before, watcher: &WatcherWrapper{
				setConfig: func(c *config.Config) { observed = c },
				refreshConfiguredAuths: func(ctx context.Context) error {
					calls++
					if calls == 1 || calls == 2 && failRollback {
						return unavailable
					}
					if len(observed.CodexKey) > 0 {
						return errors.New("uncommitted provider retained")
					}
					return ctx.Err()
				},
			}}
			result, err := service.ApplyRuntimeConfig(t.Context(), next)
			if !errors.Is(err, unavailable) || result.Applied || calls != 2 {
				t.Fatalf("apply %+v: %v, calls=%d", result, err, calls)
			}
			for _, got := range []*config.Config{service.currentConfig(), observed} {
				if got == nil || got.RequestRetry != 1 || !slices.Equal(got.APIKeys, before.APIKeys) || len(got.CodexKey) != 0 {
					t.Fatal("service and watcher must both return to the previous config")
				}
			}
			result, err = service.ApplyRuntimeConfig(t.Context(), before)
			want := 2
			if failRollback {
				want++
			}
			if err != nil || !result.Applied || result.Deduplicated == failRollback || calls != want {
				t.Fatalf("retry %+v: %v, sync count %d want %d", result, err, calls, want)
			}
		})
	}
}

func TestApplyRuntimeProxyTrustNeedsRestart(t *testing.T) {
	for _, next := range []config.TrustedProxyList{{}, {"192.0.2.1"}} {
		s := &Service{cfg: &config.Config{}}
		for round := range 2 {
			result, err := s.ApplyRuntimeConfig(t.Context(), &config.Config{TrustedProxies: next, RequestRetry: 2})
			if err != nil || !result.RestartRequired || !slices.Contains(result.RestartFields, "trusted-proxies") || result.Deduplicated != (round == 1) {
				t.Fatalf("round %d: result=%+v err=%v", round, result, err)
			}
			if active := s.currentConfig(); active.TrustedProxies != nil || active.RequestRetry != 2 {
				t.Fatal("proxy trust changed on a running listener or blocked a live update")
			}
		}
	}
}

func TestRuntimeConfigRejectsIncoherentRoutingWithoutServer(t *testing.T) {
	previous := &config.Config{RequestRetry: 2}
	requested := *previous
	requested.RequestRetry = 10
	requested.TransientErrorCooldownSeconds = -2
	s := &Service{cfg: previous}
	if _, err := s.ApplyRuntimeConfig(t.Context(), &requested); err == nil || s.cfg != previous {
		t.Fatal("invalid cooldown reached runtime")
	}
	if _, err := NewBuilder().WithConfig(&requested).WithConfigPath("fixture.yaml").Build(); err == nil {
		t.Fatal("builder accepted an invalid cooldown")
	}
}

func TestStartupRevalidatesConfigurationAfterHook(t *testing.T) {
	s := &Service{cfg: &config.Config{}}
	s.hooks.OnBeforeStart = func(cfg *config.Config) { cfg.TransientErrorCooldownSeconds = -2 }
	if err := s.applyBeforeStartConfig(); err == nil {
		t.Fatal("invalid startup hook settings reached the runtime")
	}
}
