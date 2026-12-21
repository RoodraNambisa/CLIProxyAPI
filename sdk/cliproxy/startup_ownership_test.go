package cliproxy

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func isolatedHookFixture(t *testing.T, hook func(*config.Config)) *Service {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{AuthDir: filepath.Join(dir, "auth"), RequestRetry: 1}
	service, err := NewIsolatedBuilder().WithConfig(cfg).WithConfigPath(filepath.Join(dir, "config.yaml")).WithHooks(Hooks{OnBeforeStart: hook}).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return service
}

func TestBeforeStartOwnsEffectivePolicy(t *testing.T) {
	var retained *config.Config
	s := isolatedHookFixture(t, func(next *config.Config) {
		retained = next
		next.RequestRetry = 3
		next.NonRetryableErrors = []config.NonRetryableErrorRule{{StatusCode: 400, Code: "hook-stop"}}
	})
	if err := s.applyBeforeStartConfig(); err != nil {
		t.Fatal(err)
	}
	fault := &coreauth.Error{HTTPStatus: 400, Message: `{"error":{"code":"hook-stop"}}`}
	if s.coreManager.SnapshotRequestErrorRetryPolicy()(fault) {
		t.Error("error policy ignored hook with unchanged selector")
	}
	retained.RequestRetry = 99
	retained.NonRetryableErrors[0].Code = "late"
	cfg := s.currentConfig()
	if cfg.RequestRetry != 3 || cfg.NonRetryableErrors[0].Code != "hook-stop" {
		t.Error("hook retained access to the live config")
	}
}

func TestBeforeStartRejectsPartialPublication(t *testing.T) {
	for name, edit := range map[string]func(*config.Config){
		"invalid":         func(c *config.Config) { c.TransientErrorCooldownSeconds = -2 },
		"bound-store":     func(c *config.Config) { c.AuthDir = filepath.Join(t.TempDir(), "replacement") },
		"process-profile": func(c *config.Config) { c.Pprof.Enable = true },
	} {
		t.Run(name, func(t *testing.T) {
			s := isolatedHookFixture(t, func(next *config.Config) { next.RequestRetry = 4; edit(next) })
			if err := s.applyBeforeStartConfig(); err == nil || s.currentConfig().RequestRetry != 1 {
				t.Fatal("invalid hook reached the runtime")
			}
		})
	}
}

func TestIsolatedServiceKeepsProfilingWithHost(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{AuthDir: filepath.Join(dir, "auth")}
	cfg.Pprof.Enable = true
	cfg.Pprof.Addr = "127.0.0.1:0"
	builder := NewIsolatedBuilder().WithConfig(cfg).WithConfigPath(filepath.Join(dir, "config.yaml"))
	if svc, err := builder.Build(); err == nil {
		_ = svc.Shutdown(context.Background())
		t.Fatal("isolated service exposed process-wide profiling")
	}
	svc := isolatedHookFixture(t, nil)
	if _, err := svc.ApplyRuntimeConfig(t.Context(), cfg); err == nil || svc.currentConfig().Pprof.Enable || svc.pprofServer != nil {
		t.Fatal("reload enabled process-wide profiling")
	}
}
