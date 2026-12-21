package antigravitycredits

import (
	"sync"
	"testing"
	"time"
)

func TestCreditStateLateRefreshCannotReplaceNewerDecision(t *testing.T) {
	for _, mode := range []string{"rotate", "permanent", "temporary", "stop", "success"} {
		t.Run(mode, func(t *testing.T) {
			var account Account
			now := time.Now()
			ctx, refresh := account.BeginRefresh(t.Context(), "a", now)
			if refresh == nil {
				t.Fatal("no refresh")
			}
			if _, again := account.BeginRefresh(t.Context(), "a", now); again != nil {
				t.Fatal("duplicate refresh admitted")
			}
			expectedKey := "a"
			switch mode {
			case "rotate":
				_, replacement := account.BeginRefresh(t.Context(), "b", now)
				if replacement == nil {
					t.Fatal("rotation did not begin a new refresh")
				}
				expectedKey = "b"
				replacement.Finish(Hint{Known: true, Available: true, PaidTierID: "current"}, true)
			case "permanent":
				account.Disable("a", now, time.Time{})
				account.MarkAvailable("a", now.Add(time.Second))
			case "temporary":
				account.Disable("a", now, now.Add(time.Hour))
			case "success":
				account.MarkAvailable("a", now)
			case "stop":
				account.Close()
			}
			if ctx.Err() == nil {
				t.Error("superseded refresh not canceled")
			}
			refresh.Finish(Hint{Known: true, Available: true, PaidTierID: "old"}, true)
			hint, ok := account.Hint()
			if mode == "stop" {
				if ok {
					t.Fatal("closed state republished")
				}
				return
			}
			if !ok || hint.CredentialKey != expectedKey || hint.PaidTierID == "old" || account.Refreshing() {
				t.Fatal("late refresh overwrote newer state")
			}
			switch mode {
			case "permanent", "temporary":
				if !hint.BlocksRouting(now) || hint.PermanentlyUnavailable != (mode == "permanent") {
					t.Fatal("wrong blocking state")
				}
			default:
				if !hint.Available {
					t.Fatal("success lost")
				}
			}
		})
	}
}

func TestCreditStateConcurrentClose(t *testing.T) {
	var account Account
	now := time.Now()
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() {
			_, refresh := account.BeginRefresh(t.Context(), "current", now)
			account.CoolDown("x", now, now.Add(time.Minute))
			account.Prefer("x", now, now.Add(2*time.Minute))
			refresh.Finish(Hint{Known: true, Available: true}, true)
		})
	}
	group.Go(account.Close)
	group.Wait()
	if wait, preferred := account.Deadlines("x", now); wait != 0 || preferred {
		t.Fatal("deadlines survived close")
	}
	if _, ok := account.Hint(); ok || account.Refreshing() {
		t.Fatal("late publication after close")
	}
}

func TestCreditStateCooldownAndPreferenceExpireIndependently(t *testing.T) {
	var account Account
	now := time.Now()
	account.CoolDown("model", now, now.Add(time.Minute))
	account.Prefer("model", now, now.Add(2*time.Minute))
	if remaining, prefer := account.Deadlines("model", now.Add(time.Minute)); remaining != 0 || !prefer {
		t.Fatal("cooldown erased preference")
	}
	if remaining, prefer := account.Deadlines("model", now.Add(2*time.Minute)); remaining != 0 || prefer || len(account.deadlines) != 0 {
		t.Fatal("expired state retained")
	}
}
