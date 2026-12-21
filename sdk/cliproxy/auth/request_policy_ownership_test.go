package auth

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestRequestCoolingBelongsToItsManagerAndSnapshot(t *testing.T) {
	a := NewManagerWithIsolatedModels(nil, nil, nil)
	b := NewManagerWithIsolatedModels(nil, nil, nil)
	a.SetConfig(&config.Config{DisableCooling: true})
	old := a.WithRoutingPolicySnapshot(t.Context())
	b.SetConfig(&config.Config{})
	a.SetConfig(&config.Config{})
	for _, tt := range []struct {
		name    string
		m       *Manager
		ctx     context.Context
		blocked bool
	}{
		{"in-flight", a, old, false},
		{"fresh", a, a.WithRoutingPolicySnapshot(t.Context()), true},
		{"other", b, b.WithRoutingPolicySnapshot(old), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := tt.m.Register(tt.ctx, &Auth{ID: tt.name, Provider: "claude"})
			if err != nil {
				t.Fatal(err)
			}
			wait := time.Minute
			tt.m.MarkResult(tt.ctx, Result{AuthID: c.ID, Provider: c.Provider, Model: "fixture", RetryAfter: &wait, Error: &Error{HTTPStatus: 429, Message: "fixture"}})
			stored, ok := tt.m.GetByID(c.ID)
			if !ok {
				t.Fatal("missing credential")
			}
			blocked, _, _ := isAuthBlockedForModel(stored, "fixture", time.Now())
			if blocked != tt.blocked {
				t.Fatalf("request applied the wrong cooling rule, blocked=%v", blocked)
			}
		})
	}
}

func TestRoutingSnapshotDoesNotRetainManager(t *testing.T) {
	snapshot, ref := func() (context.Context, weak.Pointer[Manager]) {
		m := NewManagerWithIsolatedModels(nil, nil, nil)
		m.SetConfig(&config.Config{})
		return m.WithRoutingPolicySnapshot(t.Context()), weak.Make(m)
	}()
	defer runtime.KeepAlive(snapshot)
	for i := 0; i < 5; i++ {
		runtime.GC()
		if ref.Value() == nil {
			return
		}
	}
	t.Fatal("retained request policy kept the credential pool alive")
}

func TestReleasedMutationContextsDropOwner(t *testing.T) {
	captured, ref := func() (context.Context, weak.Pointer[Manager]) {
		m := NewManagerWithIsolatedModels(nil, nil, nil)
		ctx, releaseMutation, err := m.LockAuthMutation(t.Context(), &Auth{ID: "fixture", Provider: "claude"})
		if err != nil {
			t.Fatal(err)
		}
		defer releaseMutation()
		ctx, releaseGraph, err := m.lockChatGPTWebDependencyMutationContext(ctx, "", nil, true)
		if err != nil {
			t.Fatal(err)
		}
		defer releaseGraph()
		ctx, releaseRefresh, err := m.refresh.keys.lock(ctx, []string{"fixture"})
		if err != nil {
			t.Fatal(err)
		}
		defer releaseRefresh()
		return ctx, weak.Make(m)
	}()
	defer runtime.KeepAlive(captured)
	for i := 0; i < 5; i++ {
		runtime.GC()
		if ref.Value() == nil {
			return
		}
	}
	t.Fatal("released mutation contexts retained manager")
}

func TestServiceRequestRulesArePublishedTogether(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	first := &config.Config{RequestRetry: 1, MaxRetryCredentials: 4, MaxRetryInterval: 9, DisableCooling: true, CommercialMode: true}
	first.Codex.OptimizeMultiAgentV2 = true
	second := &config.Config{RequestRetry: 2, MaxRetryCredentials: 5, MaxRetryInterval: 3}
	m.ApplyServiceConfig(first, nil)
	ctx := m.WithRoutingPolicySnapshot(t.Context())
	m.ApplyServiceConfig(second, &FillFirstSelector{})
	m.SetSelector(&RoundRobinSelector{})
	if r, c, d := m.retrySettings(ctx); r != 1 || c != 4 || d != 9*time.Second || !m.requestCooldownRules(ctx).disabled || !m.selectionPolicy(ctx).commercialMode {
		t.Fatal("in-flight request saw mixed policies")
	}
	if got, ok := CodexMultiAgentV2RequestSetting(ctx); !ok || !got {
		t.Fatal("lost provider setting")
	}
	check := func() {
		snapshot := m.WithRoutingPolicySnapshot(t.Context())
		r, c, d := m.retrySettings(snapshot)
		p := m.selectionPolicy(snapshot)
		mode, _ := CodexMultiAgentV2RequestSetting(snapshot)
		if p.commercialMode {
			if !mode || r != 1 || c != 4 || d != 9*time.Second || !m.requestCooldownRules(snapshot).disabled {
				t.Error("partial first publication")
			}
		} else if mode || r != 2 || c != 5 || d != 3*time.Second || m.requestCooldownRules(snapshot).disabled {
			t.Error("partial second publication")
		}
	}
	check()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			m.ApplyServiceConfig(first, nil)
			m.ApplyServiceConfig(second, nil)
		}
	}()
	for i := 0; i < 2000; i++ {
		check()
	}
	<-done
	m.SetRetryConfig(7, 11*time.Second, 8)
	m.SetConfigAndSelector(first, nil)
	if r, c, d := m.retrySettings(); r != 7 || c != 8 || d != 11*time.Second {
		t.Fatal("SDK override lost")
	}
}

func TestSteerFailsClosedAfterPolicyOwnerExpires(t *testing.T) {
	snapshot := func() context.Context {
		m := NewManagerWithIsolatedModels(nil, nil, nil)
		return m.WithRoutingPolicySnapshot(t.Context())
	}()
	for i := 0; i < 5 && routingPolicyFromContext(snapshot).owner.live.Value() != nil; i++ {
		runtime.GC()
	}
	frame, err := PrepareWebsocketSteer(snapshot, &Auth{ID: "fixture"}, &config.Config{}, func(CodexImageToolPolicy) ([]byte, error) {
		t.Fatal("expired managed request used a standalone policy")
		return nil, nil
	})
	if rejection, ok := err.(*Error); !ok || rejection.Code != "steering_policy_changed" || frame != nil {
		t.Fatalf("expected expired scope conflict, got %v", err)
	}
}

func BenchmarkRequestPolicyCapture(b *testing.B) {
	for _, n := range []int{0, 128} {
		b.Run(fmt.Sprintf("rules-%d", n), func(b *testing.B) {
			m := NewManagerWithIsolatedModels(nil, nil, nil)
			cfg := &config.Config{ModelLevelCooling: map[string]bool{}}
			for i := 0; i < n; i++ {
				name := fmt.Sprintf("model-%d", i)
				cfg.ModelLevelCooling[name] = true
				cfg.FixedErrorCooldowns = append(cfg.FixedErrorCooldowns, config.FixedErrorCooldownRule{StatusCode: 500, MessageContains: name, CooldownSeconds: 30, Scope: "model"})
			}
			m.SetConfig(cfg)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				snapshot := m.WithRoutingPolicySnapshot(ctx)
				runtime.KeepAlive(snapshot)
			}
		})
	}
}
