package auth

import (
	"fmt"
	"testing"
	"time"
)

// Include a real snapshot enumeration for the linked case. The ordinary
// path should not materialize any per-credential model state.
func BenchmarkDependencySweep(b *testing.B) {
	for _, linked := range []bool{false, true} {
		name := "NoRetained"
		if linked {
			name = "OneLinked"
		}
		b.Run(name, func(b *testing.B) {
			entries := make([]*Auth, 0, 1002)
			for i := range 1000 {
				id := fmt.Sprintf("example-%d", i)
				a := dependencyTestCodexAuth(id, id)
				a.ModelStates = map[string]*ModelState{"example": {Status: StatusActive}}
				entries = append(entries, a)
			}
			if linked {
				entries = append(entries, markCodexAuthRetainedForDependents(dependencyTestCodexAuth("source", "original"), time.Now()), dependencyTestWebAuth("dependent", "original"))
			}
			manager := NewManager(newChatGPTWebDependencyTestStore(entries...), nil, nil)
			if err := manager.Load(b.Context()); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if deleted, err := manager.ReconcileChatGPTWebDependencies(b.Context()); err != nil || len(deleted) != 0 {
					b.Fatalf("unexpected sweep: %d, %v", len(deleted), err)
				}
			}
		})
	}
}
