package management

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

// Compare concurrent status polling with other pending sessions on the same
// service. Each poll rotates through the live logins rather than a hot key.
func BenchmarkOAuthStatusPolling(b *testing.B) {
	for _, n := range []int{1, 64, 1024} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			store := newOAuthSessionStore(30 * time.Minute)
			ids := make([]string, n)
			for i := range ids {
				ids[i] = "pending-" + strconv.Itoa(i)
				store.Register(ids[i], "codex")
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					if !store.IsPending(ids[i], "codex") {
						b.Error("live login lost")
						return
					}
					i = (i + 1) % n
				}
			})
		})
	}
}

func TestOAuthExpiryBetweenStatusSweeps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newOAuthSessionStore(5 * time.Minute)
		s.Register("a", "codex")
		s.Register("b", "kimi")
		s.Register("saving", "devin")
		if !s.BeginSave("saving", "devin") {
			t.Fatal("save not admitted")
		}
		short, cancel := context.WithCancel(t.Context())
		defer cancel()
		if !s.registerPending(short, "short", "meta", cancel, nil) {
			t.Fatal("missing login")
		}
		cancel()
		if s.IsPending("short", "meta") || s.BeginSave("short", "meta") {
			t.Fatal("active login retained after cancellation")
		}
		// A lookup just before expiry must not extend another login's life.
		time.Sleep(5*time.Minute - time.Millisecond)
		if !s.IsPending("a", "codex") {
			t.Fatal("login expired early")
		}
		time.Sleep(time.Millisecond)
		if s.BeginSave("b", "kimi") {
			t.Fatal("accepted expired login before the next sweep")
		}
		if err := s.submitCallback("codex", "a", "fixture", ""); err == nil {
			t.Fatal("accepted callback for an expired login")
		}
		time.Sleep(6 * time.Minute)
		// Other expired state must be reclaimed even if it is never polled.
		if v, ok := s.Get("saving"); !ok || v.Phase != oauthSessionPhaseSaving {
			t.Fatal("in-progress commit was expired")
		}
		if remaining := len(s.sessions); remaining != 1 {
			t.Fatalf("retained %d sessions, want only the active commit", remaining)
		}
	})
}

func TestOAuthLateCompletionPreservesRejection(t *testing.T) {
	s := newOAuthSessionStore(time.Minute)
	for _, state := range []string{"denied", "cancelled"} {
		s.Register(state, "codex")
		if state == "cancelled" {
			s.Cancel(state)
		} else {
			s.SetError(state, "denied")
		}
		s.Complete(state)
		if session, ok := s.lookupSession(state, true); !ok || session.Status == "" {
			t.Fatalf("late completion erased %s", state)
		}
	}
}
