package auth

import (
	"testing"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Empty providers must not consume rotation slots, including at wraparound.
// A filtered provider has no slots even if its model shard is ready.
func TestMixedRotationSkipsEmptySegments(t *testing.T) {
	t.Parallel()
	s := newSchedulerForTest(&RoundRobinSelector{},
		&Auth{ID: "a", Provider: "gemini"}, &Auth{ID: "b", Provider: "gemini"},
		&Auth{ID: "filtered", Provider: "codex"}, &Auth{ID: "c", Provider: "claude"})
	providers := []string{"missing-a", "gemini", "codex", "missing-b", "claude", "missing-c", " GEMINI "}
	for _, filter := range []string{"tried", "denied"} {
		var tried map[string]struct{}
		if filter == "tried" {
			tried = map[string]struct{}{"filtered": {}}
		}
		allowed := func(a *Auth) bool { return filter != "denied" || a.ID != "filtered" }
		for i, want := range []string{"a", "b", "c", "a", "b", "c"} {
			got, provider, err := s.pickMixed(t.Context(), providers, "", cliproxyexecutor.Options{}, tried, allowed)
			if err != nil || got == nil || got.ID != want || provider != got.Provider {
				t.Fatalf("%s pick %d: got %v/%q, %v; want %q", filter, i, got, provider, err, want)
			}
		}
	}
}
