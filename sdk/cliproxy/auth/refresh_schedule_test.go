package auth

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

type schedulerCallback struct{ evaluate func(*Auth) bool }

func (f schedulerCallback) ShouldRefresh(_ time.Time, a *Auth) bool { return f.evaluate(a) }

type schedulerLead func() *time.Duration

func (f schedulerLead) RefreshLead() *time.Duration { return f() }

func TestRefreshScheduleCallsExtensionOutsideManagerLock(t *testing.T) {
	now := time.Now()
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	m.RegisterExecutor(schedulerTestExecutor{})
	ctx := WithSkipPersist(t.Context())
	defer m.TrafficController().Close()
	called := false
	auth := &Auth{ID: "fixture", Provider: "test", Label: "initial", Metadata: map[string]any{"nested": map[string]any{"value": "kept"}}}
	auth.Runtime = schedulerCallback{func(view *Auth) bool {
		called = true
		if !m.mu.TryLock() {
			t.Error("ShouldRefresh runs under the credential lock")
			return false
		}
		m.mu.Unlock()
		view.Label = "callback"
		view.Metadata["nested"].(map[string]any)["value"] = "changed"
		current, _ := m.GetByID(view.ID)
		if current.Label != "initial" || current.Metadata["nested"].(map[string]any)["value"] != "kept" {
			t.Error("extension can mutate the active credential")
		}
		next := &Auth{ID: view.ID, Provider: view.Provider, Label: "replacement", LastRefreshedAt: now, Metadata: map[string]any{"refresh_interval_seconds": 7200}}
		if _, err := m.Update(WithForceRuntimeReplacement(ctx), next); err != nil {
			t.Fatal(err)
		}
		return true
	}}
	if _, err := m.Register(ctx, auth); err != nil {
		t.Fatal(err)
	}
	loop := newAuthAutoRefreshLoop(m, time.Minute, 1)
	loop.handleDueAuth(ctx, now, auth.ID)
	if !called {
		t.Fatal("missing ShouldRefresh")
	}
	current, _ := m.GetByID(auth.ID)
	if current.Label != "replacement" || !current.NextRefreshAfter.IsZero() || len(loop.jobs) != 0 {
		t.Fatal("stale decision marked a replacement for refresh")
	}
}

func (m *Manager) markRefreshPending(id string, now time.Time) (authRefreshJob, bool) {
	return m.claimRefresh(id, now, nil)
}

func nextRefreshCheckAt(now time.Time, a *Auth, interval time.Duration) (time.Time, bool) {
	timing, ok := scheduleTiming(a, nil, now, interval)
	if !ok {
		return time.Time{}, false
	}
	return timing.next(now)
}

func TestRefreshLeadDoesNotBlockCredentialUpdates(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	defer m.TrafficController().Close()
	now := time.Now()
	var called bool
	a := &Auth{ID: "lead", Provider: "test", LastRefreshedAt: now, Runtime: schedulerLead(func() *time.Duration {
		called = true
		if !m.mu.TryLock() {
			t.Error("RefreshLead runs under the credential lock")
		} else {
			m.mu.Unlock()
		}
		lead := time.Hour
		return &lead
	})}
	if _, err := m.Register(WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	loop := newAuthAutoRefreshLoop(m, time.Minute, 1)
	loop.rebuild(now)
	if !called || loop.index[a.ID] == nil {
		t.Fatal("missing lead decision")
	}
}

func TestStopInvalidatesStartWaitingForRefreshDrain(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	defer m.TrafficController().Close()
	defer m.StopAutoRefresh()
	previous := newAuthAutoRefreshLoop(m, time.Hour, 1)
	draining := make(chan struct{})
	var once sync.Once
	m.refresh.cancel = func() { once.Do(func() { close(draining) }) }
	m.refresh.loop = previous
	started := make(chan struct{})
	go func() { defer close(started); m.StartAutoRefresh(t.Context(), time.Hour) }()
	<-draining
	stopped := make(chan struct{})
	go func() { defer close(stopped); m.StopAutoRefresh() }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		m.mu.RLock()
		withdrawn := m.refresh.loop == nil
		m.mu.RUnlock()
		if withdrawn {
			break
		}
		if time.Now().After(deadline) {
			close(previous.done)
			t.Fatal("stop did not withdraw the old loop")
		}
		runtime.Gosched()
	}
	close(previous.done)
	<-stopped
	<-started
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.refresh.loop != nil || m.refresh.cancel != nil {
		t.Fatal("a pending restart outlived Stop")
	}
}

func TestRefreshJobCannotClearIndependentDeadline(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	defer m.TrafficController().Close()
	ctx := WithSkipPersist(t.Context())
	a, err := m.Register(ctx, &Auth{ID: "fixture", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	job, ok := m.markRefreshPending(a.ID, time.Now())
	if !ok {
		t.Fatal("missing refresh job")
	}
	replacement := &Auth{ID: a.ID, Provider: a.Provider, NextRefreshAfter: job.pendingUntil}
	if _, err = m.Update(WithForceRuntimeReplacement(ctx), replacement); err != nil {
		t.Fatal(err)
	}
	m.clearRefreshPendingJob(job)
	current, _ := m.GetByID(a.ID)
	if !current.NextRefreshAfter.Equal(job.pendingUntil) {
		t.Fatal("a different installation happened to choose the same time")
	}
}

func BenchmarkRefreshScheduleRebuild(b *testing.B) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	defer m.TrafficController().Close()
	now := time.Now()
	m.mu.Lock()
	for i := 0; i < 2000; i++ {
		id := fmt.Sprintf("schedule-%d", i)
		a := &Auth{ID: id, Provider: "test", LastRefreshedAt: now, Metadata: map[string]any{"refresh_interval_seconds": 3600}}
		m.installAuthLocked(id, a)
	}
	m.mu.Unlock()
	loop := newAuthAutoRefreshLoop(m, time.Minute, 1)
	b.ReportAllocs()
	for b.Loop() {
		loop.rebuild(now)
	}
	if len(loop.index) != 2000 {
		b.Fatal(len(loop.index))
	}
}
