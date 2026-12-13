package auth

import (
	"fmt"
	"testing"
)

// Use the real bulk index builder outside the timed loop. Most credentials
// have no alias, and every hundredth credential has a distinct alias.
func BenchmarkCredentialTargetIndex(b *testing.B) {
	for _, size := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("pool_%d", size), func(b *testing.B) {
			m := NewManager(nil, nil, nil)
			auths := make(map[string]*Auth, size)
			for i := 0; i < size; i++ {
				id := fmt.Sprintf("fixture-%d", i)
				a := &Auth{
					ID: id, Provider: "test", Index: fmt.Sprintf("%016x", i+1), indexAssigned: true,
					Status: StatusActive, Metadata: map[string]any{"plan_type": "basic"},
				}
				if i%100 == 0 {
					a.Metadata[RoutingAliasMetadataKey] = fmt.Sprintf("team-%d", i)
				}
				auths[id] = a
			}
			auths["fixture-1"].Metadata[RoutingAliasMetadataKey] = auths["fixture-2"].Index
			auths["fixture-1"].Disabled = true
			m.mu.Lock()
			m.replaceAuthsLocked(auths, nil, false)
			m.mu.Unlock()

			for _, tc := range []struct {
				name, selector, wantID, wantCode string
			}{
				{"index", fmt.Sprintf("%016x", size), fmt.Sprintf("fixture-%d", size-1), ""},
				{"alias", "team-0", "fixture-0", ""},
				{"miss", "absent", "", "credential_target_not_found"},
				{"collision", auths["fixture-2"].Index, "", "credential_target_ambiguous"},
			} {
				b.Run(tc.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						a, err := m.ResolveCredentialTarget(tc.selector)
						if tc.wantCode == "" {
							if err != nil || a == nil || a.ID != tc.wantID {
								b.Fatalf("unexpected target for %q: %v", tc.selector, err)
							}
						} else if e, ok := err.(*Error); !ok || e.Code != tc.wantCode || a != nil {
							b.Fatalf("unexpected failure for %q: %v", tc.selector, err)
						}
					}
				})
			}
		})
	}
}
