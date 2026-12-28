package auth

import (
	"context"
	"testing"
	"time"
)

func TestSharedPreparationPreservesEachRequestProxy(t *testing.T) {
	gate := make(chan struct{})
	defer func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	}()
	exec := &chatGPTWebRequestPrepareExecutor{&requestPrepareExecutor{prepareStart: make(chan struct{}, 1), prepareGate: gate}}
	manager := NewManager(nil, nil, nil)
	manager.RegisterExecutor(exec)
	registered, err := manager.Register(WithSkipPersist(t.Context()), &Auth{
		ID: "shared-preparation", Provider: "chatgpt-web", FileName: "shared-preparation.json",
		Metadata: map[string]any{"access_token": "fixture", "lifecycle_state": LifecycleStateActive},
	})
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		a   *Auth
		err error
	}
	run := func(ctx context.Context, binding string) <-chan result {
		ch := make(chan result, 1)
		a := registered.Clone()
		a.runtimeProxyResolved = true
		a.RuntimeProxyBindingID = binding
		a.RuntimeProxyURL = "https://" + binding + ".invalid"
		go func() { v, err := manager.prepareRequestAuth(ctx, exec, a); ch <- result{v, err} }()
		return ch
	}
	first := run(t.Context(), "first")
	waitRequestPrepareStarted(t, exec.prepareStart)
	ctx := &requestPrepareDoneObservedContext{Context: t.Context(), observed: make(chan struct{})}
	second := run(ctx, "second")
	select {
	case <-ctx.observed:
	case <-time.After(3 * time.Second):
		t.Fatal("waiter failed to join")
	}
	close(gate)
	get := func(ch <-chan result, id string) *Auth {
		select {
		case got := <-ch:
			if got.err != nil || got.a == nil || got.a.EffectiveProxyBindingID() != id || got.a.EffectiveProxyURL() != "https://"+id+".invalid" {
				t.Fatalf("lost caller binding %s: %v", id, got.err)
			}
			return got.a
		case <-time.After(5 * time.Second):
			t.Fatal("prepare did not finish")
			return nil
		}
	}
	left, right := get(first, "first"), get(second, "second")
	if exec.prepareCalls.Load() != 1 || left == right {
		t.Fatal("each caller needs its own view of one shared result")
	}
	left.Metadata["fixture_mutation"] = true
	if right.Metadata["fixture_mutation"] != nil {
		t.Fatal("shared mutable metadata")
	}
}
