package auth

import (
	"sync"
	"testing"
)

type reentrantConditionalExecutor struct {
	*replaceAwareExecutor
	manager *Manager
}

func (e *reentrantConditionalExecutor) CloseExecutionSession(id string) {
	e.replaceAwareExecutor.CloseExecutionSession(id)
	e.manager.RegisterExecutor(&replaceAwareExecutor{id: "other"})
}

func TestConditionalExecutorBindingKeepsExistingOwnership(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	first := &lifecycleReplaceAwareExecutor{replaceAwareExecutor: &replaceAwareExecutor{id: "codex"}}
	unused := &lifecycleReplaceAwareExecutor{replaceAwareExecutor: &replaceAwareExecutor{id: "codex"}}
	if !manager.RegisterExecutorIfTypeChanged(first) || manager.RegisterExecutorIfTypeChanged(unused) {
		t.Fatal("conditional installation did not preserve an existing type")
	}
	if current, _ := manager.Executor("codex"); current != first {
		t.Fatal("unused wrapper replaced the installed executor")
	}
	if manager.RegisterExecutorIfTypeChanged(first) {
		t.Fatal("the already owned instance was treated as a replacement")
	}
	if first.CloseCalls() != 0 || unused.CloseCalls() != 0 || len(first.ClosedSessionIDs()) != 0 || len(unused.ClosedSessionIDs()) != 0 {
		t.Fatal("rejected binding closed installed or caller-owned state")
	}
	if err := manager.CloseExecutors(); err != nil {
		t.Fatal(err)
	}
	if first.CloseCalls() != 1 || unused.CloseCalls() != 0 {
		t.Fatal("shutdown changed rejected executor ownership")
	}
	if manager.RegisterExecutorIfTypeChanged(unused) || unused.CloseCalls() != 0 {
		t.Fatal("conditional registration took ownership after shutdown")
	}
	if manager.RegisterExecutorIfTypeChanged(first) || first.CloseCalls() != 1 {
		t.Fatal("an already closed owned instance was closed twice")
	}
	if manager.RegisterExecutorIfTypeChanged(nil) || manager.RegisterExecutorIfTypeChanged(&replaceAwareExecutor{}) {
		t.Fatal("invalid executor was installed")
	}
}

func TestConditionalExecutorTypeReplacementSupportsNonComparableValues(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	base := &replaceAwareExecutor{id: "codex"}
	manager.RegisterExecutor(nonComparableReplaceAwareExecutor{replaceAwareExecutor: base, marker: []byte("fixture")})
	next := &replaceAwareExecutor{id: "codex"}
	if !manager.RegisterExecutorIfTypeChanged(next) || len(base.ClosedSessionIDs()) != 1 {
		t.Fatal("different executor type was not replaced and closed")
	}
	forced := &replaceAwareExecutor{id: "codex"}
	manager.RegisterExecutor(forced)
	if current, _ := manager.Executor("codex"); current != forced || len(next.ClosedSessionIDs()) != 1 {
		t.Fatal("unconditional replacement behavior changed")
	}
}

func TestConditionalExecutorCleanupCanReenterManager(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	previous := &reentrantConditionalExecutor{replaceAwareExecutor: &replaceAwareExecutor{id: "codex"}, manager: manager}
	manager.RegisterExecutor(previous)
	if !manager.RegisterExecutorIfTypeChanged(&replaceAwareExecutor{id: "codex"}) {
		t.Fatal("type replacement was not installed")
	}
	if _, ok := manager.Executor("other"); !ok {
		t.Fatal("cleanup callback did not run outside registration locks")
	}
}

func TestFallbackExecutorCannotTakeAnExplicitRegistration(t *testing.T) {
	m := NewManager(nil, nil, nil)
	newProvider := func() *lifecycleReplaceAwareExecutor {
		return &lifecycleReplaceAwareExecutor{replaceAwareExecutor: &replaceAwareExecutor{id: "example"}}
	}
	first, second, explicit, rejected := newProvider(), newProvider(), newProvider(), newProvider()
	if !m.RegisterFallbackExecutor(first) || !m.RegisterFallbackExecutor(second) || first.CloseCalls() != 1 {
		t.Fatal("a managed adapter could not follow a reload")
	}
	m.RegisterExecutor(explicit)
	if second.CloseCalls() != 1 || m.RegisterFallbackExecutor(rejected) {
		t.Fatal("explicit registration lost to a fallback of the same type")
	}
	if explicit.CloseCalls() != 0 || rejected.CloseCalls() != 0 {
		t.Fatal("a rejected fallback closed a live or caller-owned executor")
	}
	m.UnregisterExecutor("example")
	if explicit.CloseCalls() != 1 || !m.RegisterFallbackExecutor(rejected) {
		t.Fatal("provider could not be rebound after removal")
	}
	if err := m.CloseExecutors(); err != nil {
		t.Fatal(err)
	}
	unused := newProvider()
	if m.RegisterFallbackExecutor(unused) || unused.CloseCalls() != 0 || rejected.CloseCalls() != 1 {
		t.Fatal("shutdown admitted or closed an unowned adapter")
	}
}

func TestFallbackExecutorConcurrentExplicitRegistration(t *testing.T) {
	m := NewManager(nil, nil, nil)
	explicit := &lifecycleReplaceAwareExecutor{replaceAwareExecutor: &replaceAwareExecutor{id: "example"}}
	ready := make(chan struct{})
	var started sync.WaitGroup
	started.Go(func() {
		<-ready
		m.RegisterExecutor(explicit)
	})
	for range 32 {
		started.Go(func() {
			candidate := &lifecycleReplaceAwareExecutor{replaceAwareExecutor: &replaceAwareExecutor{id: "example"}}
			<-ready
			if !m.RegisterFallbackExecutor(candidate) && candidate.CloseCalls() != 0 {
				t.Error("a rejected adapter was closed")
			}
		})
	}
	close(ready)
	started.Wait()
	if current, ok := m.Executor("example"); !ok || current != explicit || explicit.CloseCalls() != 0 {
		t.Fatal("automatic refresh displaced the explicit registration")
	}
	if err := m.CloseExecutors(); err != nil || explicit.CloseCalls() != 1 {
		t.Fatal("explicit adapter was not closed exactly once")
	}
}
