package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func TestOperatorVerificationLimits(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthConcurrency: 1, PerAuthRequestLimit: 2, PerAuthRequestWindowMinutes: 60}})
	executor := schedulerTestExecutor{}
	m.RegisterExecutor(executor)
	a, err := m.Register(t.Context(), &Auth{ID: "fixture", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	fixed := time.Now()
	m.authRequestLimiter().now = func() time.Time { return fixed }
	slot, err := m.ReserveVerificationAttempt(t.Context(), a, executor)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.ReserveVerificationAttempt(t.Context(), a, executor); err == nil {
		t.Fatal("verification exceeded concurrency")
	}
	slot.AbandonReservation()
	slot, err = m.ReserveVerificationAttempt(t.Context(), a, executor)
	if err != nil {
		t.Fatal(err)
	}
	slot.AbandonReservation()
	if _, err := m.ReserveVerificationAttempt(t.Context(), a, executor); err == nil {
		t.Fatal("verification exceeded request window")
	}
}

type staleOAuthRefresher struct {
	schedulerTestExecutor
	entered chan struct{}
}

func (e staleOAuthRefresher) Refresh(ctx context.Context, a *Auth) (*Auth, error) {
	close(e.entered)
	<-ctx.Done()
	// Simulate a transport returning a late success after retirement.
	a.Metadata["access_token"] = "stale"
	return a, nil
}

func TestOperatorRefreshRejectedAfterReplacement(t *testing.T) {
	m := NewManager(nil, nil, nil)
	executor := staleOAuthRefresher{entered: make(chan struct{})}
	m.RegisterExecutor(executor)
	a, err := m.Register(t.Context(), &Auth{ID: "fixture", Provider: "test", Metadata: map[string]any{"access_token": "old", "refresh_token": "fixture"}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- m.ForceRefreshOAuth(t.Context(), a) }()
	select {
	case <-executor.entered:
	case err := <-done:
		t.Fatalf("refresh skipped: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not begin")
	}
	next := &Auth{ID: "fixture", Provider: "test", Metadata: map[string]any{"access_token": "replacement"}, Disabled: true}
	if _, err := m.Update(WithForceRuntimeReplacement(t.Context()), next); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("late refresh was accepted")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("refresh not canceled")
	}
	after, _ := m.GetByID(a.ID)
	if !after.Disabled || authAccessToken(after) != "replacement" {
		t.Fatal("replacement overwritten")
	}
}

func TestVerificationPreservesRestoredFixedCooldown(t *testing.T) {
	for _, scope := range []string{"auth", "model"} {
		t.Run(scope, func(t *testing.T) {
			const id = "fixed.json"
			cfg := &config.Config{
				AuthDir: t.TempDir(), SaveCooldownStatus: true, NoCooldownStatusCodes: []int{401},
				FixedErrorCooldowns: []config.FixedErrorCooldownRule{{StatusCode: 401, MessageContains: "restricted", Scope: scope, CooldownSeconds: 1800}},
			}
			start := func() *Manager {
				m := NewManager(&lifecycleLoadStore{auths: []*Auth{{ID: id, FileName: id, Provider: "test"}}}, nil, nil)
				m.SetConfig(cfg)
				if err := m.Load(t.Context()); err != nil {
					t.Fatal(err)
				}
				return m
			}
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(id, "test", []*registry.ModelInfo{{ID: "one"}})
			t.Cleanup(func() { reg.UnregisterClient(id) })
			m := start()
			m.MarkResult(t.Context(), Result{AuthID: id, Model: "one", Error: &Error{HTTPStatus: 401, Message: "restricted"}})
			m = start()
			a, _ := m.GetByID(id)
			if !a.NextRetryAfter.After(time.Now()) || a.CooldownScope != scope {
				t.Fatalf("not restored: %v %s", a.NextRetryAfter, a.CooldownScope)
			}
			refreshed := a.Clone()
			if resumed := clearUnauthorizedRefreshState(refreshed, time.Now(), true); len(resumed) != 0 || !refreshed.NextRetryAfter.Equal(a.NextRetryAfter) {
				t.Fatal("refresh cleared fixed 401")
			}
			if state := a.ModelStates["one"]; state != nil && !preserveInFlightCooldown(state, "retry", time.Now(), state.NextRetryAfter) {
				t.Fatal("replay cleared fixed 401")
			}
			changed, err := m.CompleteInferenceVerification(t.Context(), a, "one", "one")
			if changed || !errors.Is(err, ErrVerificationConflict) {
				t.Fatalf("verification changed=%t err=%v", changed, err)
			}
		})
	}
}
