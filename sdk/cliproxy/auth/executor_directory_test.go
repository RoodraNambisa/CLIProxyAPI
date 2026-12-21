package auth

import (
	"testing"
	"time"
)

func TestExecutorDirectoryUsesCanonicalProviderForAllOperations(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	defer m.CloseExecutors()
	first := &lifecycleReplaceAwareExecutor{replaceAwareExecutor: &replaceAwareExecutor{id: "  Mixed-Provider  "}}
	m.RegisterExecutor(first)
	if current, found := m.Executor("mixed-provider"); !found || current != first {
		t.Error("canonical provider did not resolve")
	}
	fallback := &replaceAwareExecutor{id: "MIXED-provider"}
	if m.RegisterFallbackExecutor(fallback) {
		t.Error("case variant shadowed explicit registration")
	}
	m.UnregisterExecutor("MIXED-Provider")
	if _, found := m.Executor(first.id); found || first.CloseCalls() != 1 {
		t.Error("unregister did not retire the original registration once")
	}
}

func TestExecutorLookupIndependentOfCredentialPublication(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	current := &replaceAwareExecutor{id: "fixture"}
	m.RegisterExecutor(current)
	defer m.CloseExecutors()
	m.mu.Lock()
	defer m.mu.Unlock()
	complete := make(chan ProviderExecutor, 1)
	go func() { e, _ := m.Executor("fixture"); complete <- e }()
	select {
	case got := <-complete:
		if got != current {
			t.Fatal("wrong executor")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("registry read waited for unrelated credential publication")
	}
}

func BenchmarkProviderDirectoryRead(b *testing.B) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	m.RegisterExecutor(&replaceAwareExecutor{id: "fixture"})
	b.Cleanup(func() { _ = m.CloseExecutors() })
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, ok := m.Executor("fixture"); !ok {
				b.Error("missing executor")
				return
			}
		}
	})
}

func TestExecutorDirectoryKeepsPublishedBindingsDuringReplacement(t *testing.T) {
	var directory executorDirectory
	old := &replaceAwareExecutor{id: "same"}
	next := &replaceAwareExecutor{id: "same"}
	directory.register("same", old, executorReplace)
	initial := directory.snapshot()
	change := directory.register("same", next, executorReplace)
	if change.retire == nil {
		t.Fatal("missing retirement")
	}
	change.retire.run("replaced", "same")
	directory.register("second", &replaceAwareExecutor{id: "second"}, executorReplace)
	second := directory.snapshot()
	removed := directory.unregister("same")
	if removed.retire == nil {
		t.Fatal("missing retirement on removal")
	}
	removed.retire.run("unregistered", "same")
	if len(initial) != 1 || initial["same"] != old || second["same"] != next || directory.lookup("same") != nil {
		t.Fatal("version changed after publication")
	}
}
