package helps

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestClientHistoryFollowsServiceLifetime(t *testing.T) {
	var a, b ClientSessions
	defer a.Close()
	defer b.Close()
	first := a.CachedSessionID("local")
	peer := b.CachedSessionID("local")
	if first == peer || a.CachedUserID("local") == b.CachedUserID("local") {
		t.Fatal("services shared generated state")
	}
	conversation := func(s *ClientSessions, caller string) DevinConversation {
		return s.DevinConversation(t.Context(), core.Request{}, core.Options{Metadata: map[string]any{core.CallerScopeMetadataKey: caller}})
	}
	next := func(conv DevinConversation) int { return conv.sessions.turn(conv.caller, "example") }
	alice := conversation(&a, "alice")
	bob := conversation(&a, "bob")
	other := conversation(&b, "alice")
	if next(alice) != 0 || next(alice) != 1 || next(bob) != 0 || next(other) != 0 || next(alice) != 2 {
		t.Fatal("counter not scoped to service and caller")
	}
	a.Close()
	if a.CachedSessionID("local") == first || next(alice) != 0 || next(alice) != 0 {
		t.Fatal("late reads recreated state")
	}
	if peer != b.CachedSessionID("local") || next(other) != 1 {
		t.Fatal("closed a peer's state")
	}
}
func TestClientHistoryCoalescesFirstAndExpiresLastAccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var owner ClientSessions
		defer owner.Close()
		var g sync.WaitGroup
		var results [64]string
		for i := range results {
			g.Go(func() { results[i] = owner.CachedSessionID("local") })
		}
		g.Wait()
		for _, id := range results {
			if id == "" || id != results[0] {
				t.Fatal("divergent ids on a cold cache")
			}
		}
		time.Sleep(sessionIDTTL - time.Minute)
		if owner.CachedSessionID("local") != results[0] {
			t.Fatal("early expiry")
		}
		time.Sleep(5 * time.Minute)
		if owner.CachedSessionID("local") != results[0] {
			t.Fatal("access did not renew entry")
		}
		time.Sleep(sessionIDTTL)
		synctest.Wait()
		if owner.CachedSessionID("local") == results[0] {
			t.Fatal("idle entry survived TTL")
		}
	})
}
