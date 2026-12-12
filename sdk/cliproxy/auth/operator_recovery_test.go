package auth

import (
	"context"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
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
