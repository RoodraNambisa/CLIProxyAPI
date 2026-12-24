package auth

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type observedLogin struct {
	loginFixture
	execute func(context.Context)
}

func (a observedLogin) Login(ctx context.Context, cfg *config.Config, opts *LoginOptions) (*coreauth.Auth, error) {
	a.execute(ctx)
	return loginFixture(func() {}).Login(ctx, cfg, opts)
}

type loginMirror struct {
	coreauth.Store
	root   string
	writes int
}

func (s *loginMirror) SetBaseDir(path string) { s.root = path }
func (s *loginMirror) AuthDir() string        { return s.root }
func (s *loginMirror) Save(context.Context, *coreauth.Auth) (string, error) {
	s.writes++
	return "example", nil
}

func TestLoginRefusesRetargetedMirror(t *testing.T) {
	root := t.TempDir()
	m := &loginMirror{root: root}
	manager := NewManager(m, loginFixture(func() {}))
	if _, _, err := manager.Login(t.Context(), "test", &config.Config{AuthDir: t.TempDir()}, nil); err == nil || m.root != root || m.writes != 0 {
		t.Fatal("login redirected a bound mirror")
	}
	for _, dir := range []string{"", root} {
		if _, _, err := manager.Login(t.Context(), "test", &config.Config{AuthDir: dir}, nil); err != nil || m.root != root {
			t.Fatal("valid mirror root was not preserved", err)
		}
	}
}

func TestLoginStoreRetirementEndsInteractiveWait(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	mirror := &loginMirror{}
	mgr := NewManager(mirror, observedLogin{execute: func(ctx context.Context) {
		close(entered)
		select {
		case <-ctx.Done():
		case <-release:
		}
	}})
	done := make(chan error, 1)
	go func() { _, _, err := mgr.Login(t.Context(), "test", nil, nil); done <- err }()
	<-entered
	mgr.SetStore(mirror)
	select {
	case err := <-done:
		if err == nil || mirror.writes != 0 {
			t.Fatal("retired login saved a late result")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("store replacement did not release interactive login")
	}
}

func TestLoginCancellationProtectsPersistence(t *testing.T) {
	for _, cancelBefore := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		if cancelBefore {
			cancel()
		}
		mirror := &loginMirror{}
		attempts := 0
		mgr := NewManager(mirror, loginFixture(func() { attempts++; cancel() }))
		_, _, err := mgr.Login(ctx, "test", nil, nil)
		cancel()
		if !errors.Is(err, context.Canceled) || mirror.writes != 0 || cancelBefore && attempts != 0 {
			t.Errorf("cancelBefore=%t, login attempts=%d, writes=%d, err=%v", cancelBefore, attempts, mirror.writes, err)
		}
	}
}

func TestKimiRefreshLeadIndependent(t *testing.T) {
	old := NewKimiAuthenticator().RefreshLead()
	previous := *old
	defer func() { *old = previous }()
	*old = 0
	if *NewKimiAuthenticator().RefreshLead() != 5*time.Minute {
		t.Fatal("shared mutable refresh lead")
	}
}

type legacyLoginStore struct {
	coreauth.Store
	root    string
	begun   chan struct{}
	release chan struct{}
}

func (s *legacyLoginStore) SetBaseDir(path string) { s.root = path }
func (s *legacyLoginStore) Save(ctx context.Context, _ *coreauth.Auth) (string, error) {
	if s.root == "first" {
		close(s.begun)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-s.release:
		}
	}
	return s.root, nil
}

func TestLegacyLoginDirectoryStaysBoundUntilSaveReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &legacyLoginStore{begun: make(chan struct{}), release: make(chan struct{})}
		manager := NewManager(s, loginFixture(func() {}))
		done := make(chan string, 1)
		go func() {
			_, path, err := manager.Login(t.Context(), "test", &config.Config{AuthDir: "first"}, nil)
			if err != nil {
				t.Error(err)
			}
			done <- path
		}()
		<-s.begun
		queued, cancel := context.WithCancel(t.Context())
		defer cancel()
		second := make(chan error, 1)
		go func() {
			_, _, err := manager.Login(queued, "test", &config.Config{AuthDir: "next"}, nil)
			second <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-second; !errors.Is(err, context.Canceled) {
			t.Error("queued save was not cancelled", err)
		}
		manager.SetStore(nil)
		close(s.release)
		if path := <-done; path != "first" {
			t.Error("active save was redirected")
		}
	})
}
