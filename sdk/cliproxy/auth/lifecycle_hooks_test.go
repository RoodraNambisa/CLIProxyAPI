package auth

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type hookProbe struct {
	NoopHook
	apply  func(*Auth)
	result func(Result)
}

func (h *hookProbe) OnAuthUpdated(_ context.Context, a *Auth) {
	if h.apply != nil {
		h.apply(a)
	}
}

func TestSubscribeHookRemovalDoesNotReplaceLaterRegistrations(t *testing.T) {
	m := NewManager(nil, nil, nil)
	var host, owned, later int
	first := &hookProbe{result: func(Result) { host++ }}
	second := &hookProbe{result: func(Result) { owned++ }}
	last := &hookProbe{result: func(Result) { later++ }}
	m.SetHook(first)
	detach := m.SubscribeHook(second)
	captured := m.Hook()
	m.AddHook(last)
	captured.OnResult(t.Context(), Result{})
	detach()
	detach()
	captured.OnResult(t.Context(), Result{})
	m.Hook().OnResult(t.Context(), Result{})
	if host != 3 || owned != 1 || later != 1 {
		t.Fatalf("host/owned/later = %d/%d/%d", host, owned, later)
	}
	detach = m.SubscribeHook(second)
	m.SetHook(second)
	detach()
	if m.Hook() != second {
		t.Fatal("unsubscribe removed the replacement hook")
	}
}

func TestSubscriptionCanRevokeItselfDuringDispatch(t *testing.T) {
	m := NewManager(nil, nil, nil)
	var unsubscribe func()
	var calls int
	unsubscribe = m.SubscribeHook(&hookProbe{result: func(Result) {
		calls++
		unsubscribe()
	}})
	captured := m.Hook()
	captured.OnResult(t.Context(), Result{})
	captured.OnResult(t.Context(), Result{})
	if calls != 1 {
		t.Fatalf("called revoked subscription %d times", calls)
	}
}

func TestConcurrentSubscriptionRemovalAndNotification(t *testing.T) {
	m := NewManager(nil, nil, nil)
	var calls atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			cancel := m.SubscribeHook(&hookProbe{result: func(Result) { calls.Add(1) }})
			m.Hook().OnResult(t.Context(), Result{})
			cancel()
		})
	}
	wg.Wait()
	if calls.Load() < 20 {
		t.Fatal("missed an active subscription")
	}
	if _, noop := m.Hook().(NoopHook); !noop {
		t.Fatal("detached hooks were retained")
	}
}
func (h *hookProbe) OnAuthRegistered(_ context.Context, a *Auth) {
	if h.apply != nil {
		h.apply(a)
	}
}
func (h *hookProbe) OnResult(_ context.Context, r Result) {
	if h.result != nil {
		h.result(r)
	}
}

func TestConcurrentHookRegistrationKeepsEveryObserver(t *testing.T) {
	var received atomic.Int32
	m := NewManager(nil, nil, nil)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			<-start
			m.AddHook(&hookProbe{result: func(Result) { received.Add(1) }})
		})
	}
	close(start)
	wg.Wait()
	m.Hook().OnResult(t.Context(), Result{Success: true})
	if n := received.Load(); n != 64 {
		t.Fatalf("got %d of 64 callbacks", n)
	}
}

func TestHookObserversCannotEditEachOthersEvents(t *testing.T) {
	change := &hookProbe{
		apply:  func(a *Auth) { a.Metadata["note"] = "modified"; a.Metadata["tags"].([]any)[0] = "modified" },
		result: func(r Result) { r.Error.Code = "modified"; *r.RetryAfter = 0 },
	}
	check := func(a *Auth) {
		if a.Metadata["note"] != "original" || a.Metadata["tags"].([]any)[0] != "original" {
			t.Error("an observer changed another credential snapshot")
		}
	}
	var observed int
	m := NewManager(nil, nil, change)
	m.AddHook(&hookProbe{apply: func(a *Auth) { observed++; check(a) }, result: func(r Result) {
		if r.Error.Code != "original" || *r.RetryAfter != time.Second {
			t.Error("an observer changed another result")
		}
	}})
	a, err := m.Register(WithSkipPersist(t.Context()), &Auth{ID: "a", Provider: "test", Metadata: map[string]any{"note": "original", "tags": []any{"original"}}})
	if err != nil {
		t.Fatal(err)
	}
	check(a)
	a, ok, err := m.UpdateIfCurrent(WithSkipPersist(t.Context()), a, a.Clone())
	if err != nil || !ok {
		t.Fatalf("update %v", err)
	}
	check(a)
	current, _ := m.GetByID("a")
	check(current)
	if observed != 2 {
		t.Errorf("observed %d events", observed)
	}
	retry := time.Second
	result := Result{Error: &Error{Code: "original"}, RetryAfter: &retry}
	m.Hook().OnResult(t.Context(), result)
	if retry != time.Second || result.Error.Code != "original" {
		t.Error("callback edited caller result")
	}
}
