package auth

import (
	"runtime"
	"testing"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Lock acquisition may outlast a token or cooldown. Wait for the scheduler
// to own the first provider, then publish the deadline under the second
// provider's lock. This avoids a sleep or a dependency on timer precision.
func TestMixedSelectionChecksTimeAfterProviderLocks(t *testing.T) {
	for _, expired := range []bool{true, false} {
		name := "cooldown_elapsed"
		if expired {
			name = "token_expired"
		}
		t.Run(name, func(t *testing.T) {
			s := newSchedulerForTest(&RoundRobinSelector{}, &Auth{ID: "a", Provider: "alpha"}, &Auth{ID: "b", Provider: "beta"})
			first, last := s.providers["alpha"], s.providers["beta"]
			last.mu.Lock()
			result := make(chan *Auth, 1)
			go func() {
				a, _, _ := s.pickMixed(t.Context(), []string{"beta", "alpha"}, "", core.Options{}, map[string]struct{}{"a": {}})
				result <- a
			}()
			until := time.Now().Add(5 * time.Second)
			for first.mu.TryLock() {
				first.mu.Unlock()
				if time.Now().After(until) {
					last.mu.Unlock()
					<-result
					t.Fatal("selection did not acquire the first provider")
				}
				runtime.Gosched()
			}
			// Construct the second shard in its state before the deadline.
			deadline := time.Now()
			meta := last.auths["b"]
			if expired {
				meta.hasAccessTokenExpiry = true
				meta.accessTokenExpiresAt = deadline
			} else {
				meta.auth.Unavailable = true
				meta.auth.Quota.Exceeded = true
				meta.auth.NextRetryAfter = deadline
			}
			last.ensureModelLocked("", deadline.Add(-time.Second))
			last.mu.Unlock()
			picked := <-result
			if expired && picked != nil {
				t.Fatal("selected an expired credential after waiting")
			}
			if !expired && (picked == nil || picked.ID != "b") {
				t.Fatal("missed recovered credential after waiting")
			}
		})
	}
}
