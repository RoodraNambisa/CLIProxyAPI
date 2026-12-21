package cliproxy

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

type startupTokenProvider func(context.Context, *config.Config) error

func (f startupTokenProvider) Load(ctx context.Context, cfg *config.Config) (*TokenClientResult, error) {
	return nil, f(ctx, cfg)
}

func runFixtureBuilder(t *testing.T) *Builder {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{Host: "127.0.0.1", Port: 0, AuthDir: filepath.Join(dir, "auth"), UsageStatisticsPersistenceEnabled: new(false)}
	cfg.ProxyURL = "direct"
	return NewIsolatedBuilder().WithConfig(cfg).WithConfigPath(filepath.Join(dir, "config.yaml"))
}

func runFixtureService(t *testing.T, b *Builder) (*Service, <-chan error) {
	t.Helper()
	svc, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := svc.Shutdown(stopCtx); err != nil {
			t.Error(err)
		}
	})
	go func() { done <- svc.Run(ctx) }()
	return svc, done
}

func TestShutdownInterruptsStartup(t *testing.T) {
	for _, phase := range []string{"credentials", "watcher", "sync"} {
		t.Run(phase, func(t *testing.T) {
			started := make(chan struct{})
			exited := make(chan struct{})
			var disposed atomic.Int32
			wait := func(ctx context.Context) error {
				close(started)
				defer close(exited)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(8 * time.Second):
					return errors.New("startup not canceled")
				}
			}
			b := runFixtureBuilder(t).WithWatcherFactory(func(string, string, func(*config.Config)) (*WatcherWrapper, error) {
				return &WatcherWrapper{
					start: func(ctx context.Context) error {
						if phase == "watcher" {
							return wait(ctx)
						}
						return nil
					},
					waitForAuthUpdates: func(ctx context.Context) error {
						if phase == "sync" {
							return wait(ctx)
						}
						return nil
					},
					stop: func() error { disposed.Add(1); return nil },
				}, nil
			})
			if phase == "credentials" {
				b.WithTokenClientProvider(startupTokenProvider(func(ctx context.Context, cfg *config.Config) error {
					cfg.RequestRetry = 123
					return wait(ctx)
				}))
			}
			s, done := runFixtureService(t, b)
			select {
			case <-started:
			case err := <-done:
				t.Fatalf("service stopped before test: %v", err)
			case <-time.After(7 * time.Second):
				t.Fatal("startup timeout")
			}
			if s.currentConfig().RequestRetry == 123 {
				t.Error("provider mutated live settings")
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if err := s.Shutdown(stopCtx); err != nil {
				t.Fatal(err)
			}
			select {
			case <-exited:
			default:
				t.Fatal("shutdown returned before startup callback exited")
			}
			select {
			case <-done:
			case <-stopCtx.Done():
				t.Fatal("Run still waiting for its parent after Shutdown")
			}
			want := int32(1)
			if phase == "credentials" {
				want = 0
			}
			if disposed.Load() != want || s.startupState.Ready() {
				t.Fatal("late watcher start or stale readiness")
			}
		})
	}
}

func TestServiceHooksMayStopTheirOwnRun(t *testing.T) {
	for _, phase := range []string{"before", "after"} {
		t.Run(phase, func(t *testing.T) {
			var svc *Service
			result := make(chan error, 1)
			stop := func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				result <- svc.Shutdown(ctx)
			}
			var err error
			hooks := Hooks{}
			if phase == "before" {
				hooks.OnBeforeStart = func(*config.Config) { stop() }
			} else {
				hooks.OnAfterStart = func(*Service) { stop() }
			}
			svc, err = runFixtureBuilder(t).WithHooks(hooks).Build()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			err = svc.Run(ctx)
			select {
			case stopErr := <-result:
				if stopErr != nil {
					t.Error(stopErr)
				}
			default:
				t.Fatalf("hook skipped: %v", err)
			}
			if ctx.Err() != nil || svc.startupState.Ready() {
				t.Fatalf("continued startup after stop: %v", err)
			}
		})
	}
}

func TestRunLifecycleRejectsDuplicateAndRestart(t *testing.T) {
	entered := make(chan struct{})
	var calls atomic.Int32
	b := runFixtureBuilder(t).WithTokenClientProvider(startupTokenProvider(func(ctx context.Context, cfg *config.Config) error {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-ctx.Done()
		return ctx.Err()
	}))
	s, done := runFixtureService(t, b)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("unexpected startup failure: %v", err)
	case <-ctx.Done():
		t.Fatal("startup timeout")
	}
	if err := s.Run(ctx); !errors.Is(err, errServiceStarted) || calls.Load() != 1 {
		t.Fatalf("duplicate Run returned %v", err)
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("original Run did not stop")
	}
	if err := s.Run(ctx); !errors.Is(err, errServiceShuttingDown) || calls.Load() != 1 {
		t.Fatalf("restart returned %v", err)
	}
}

func TestRunLifecycleWaiterTimeoutPreservesCleanup(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	exited := make(chan struct{})
	b := runFixtureBuilder(t).WithTokenClientProvider(startupTokenProvider(func(ctx context.Context, _ *config.Config) error {
		close(entered)
		<-ctx.Done()
		<-release
		close(exited)
		return ctx.Err()
	}))
	s, done := runFixtureService(t, b)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("unexpected startup failure: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("startup timeout")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Shutdown(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter returned %v", err)
	}
	select {
	case <-s.shutdownDone:
		t.Fatal("shutdown completed before cleanup")
	default:
	}
	unblock()
	ctx, finish := context.WithTimeout(t.Context(), 5*time.Second)
	defer finish()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
	default:
		t.Fatal("second waiter missed pending cleanup")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("Run did not stop")
	}
}

type hostLifecycleObserver struct{ coreauth.NoopHook }

func TestServiceShutdownOnlyRemovesOwnedHook(t *testing.T) {
	svc, err := runFixtureBuilder(t).Build()
	if err != nil {
		t.Fatal(err)
	}
	m := svc.coreManager
	host := &hostLifecycleObserver{}
	m.SetHook(host)
	svc.installAuthMaintenanceHook(t.Context())
	if m.Hook() == host {
		t.Fatal("service did not subscribe")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := svc.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if m.Hook() != host {
		t.Error("manager still retains the stopped service")
	}
	svc.installAuthMaintenanceHook(ctx)
	if m.Hook() != host {
		t.Error("a late start reinstalled a stopped service")
	}
}
