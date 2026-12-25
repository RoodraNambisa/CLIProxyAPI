package executor

import (
	"strconv"
	"testing"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

func TestChatGPTWebAccountInfoPendingReentryMaintainsOrder(t *testing.T) {
	for _, periodic := range []bool{true, false} {
		name := "priority"
		if periodic {
			name = "periodic"
		}
		t.Run(name, func(t *testing.T) {
			r := newChatGPTWebAccountInfoRuntime(nil, nil)
			defer r.close()
			r.started = true
			r.cfg.PeriodicRefreshMinutes = 1
			r.cfg.RefreshWorkers = 1
			r.cfg.RefreshQueueSize = 2
			r.busy = 3
			add := func(id string) {
				if periodic {
					r.addPeriodicPendingLocked(chatgptwebauth.AccountInfoRefreshTarget{AuthID: id})
					return
				}
				r.setPendingTriggerLocked(id, chatGPTWebAccountInfoTriggerForce)
			}
			drop := func(id string) {
				if periodic {
					r.deletePeriodicPendingLocked(id)
					return
				}
				r.deletePendingTriggerLocked(id)
			}
			add("first")
			add("replaced")
			add("second")
			drop("replaced")
			for i := range 4096 {
				id := strconv.Itoa(i)
				add(id)
				drop(id)
			}
			add("replaced")
			slots := len(r.triggerOrder.items) + len(r.periodicPending.items)
			if slots > 64 {
				t.Errorf("three waiting targets retained %d slots", slots)
			}
			r.busy = 0
			r.drainPendingTriggersLocked()
			r.drainPeriodicPendingLocked()
			for _, id := range []string{"first", "second", "replaced"} {
				work, ok := r.dequeueLocked()
				if !ok || work.target.AuthID != id {
					t.Fatalf("next ready target: got %q, want %q", work.target.AuthID, id)
				}
				r.releaseWorkEpochLocked(work)
			}
		})
	}
}

func TestAccountInfoWaitListKeepsFirstValueAcrossCompaction(t *testing.T) {
	var q accountInfoWaitList[int]
	for i := range 10000 {
		key := strconv.Itoa(i)
		if !q.add(key, i) || q.add(key, -1) {
			t.Fatalf("duplicate admitted at %d", i)
		}
	}
	// Force several compactions, including holes between live entries.
	for i := range 10000 {
		if i%17 != 0 {
			q.remove(strconv.Itoa(i))
		}
	}
	for i := 0; i < 10000; i += 17 {
		key, value := q.front()
		if key != strconv.Itoa(i) || value != i {
			t.Fatalf("got %s=%d, want %d", key, value, i)
		}
		q.remove(key)
		q.remove(key)
	}
	if q.len() != 0 || len(q.items) != 0 || q.head != 0 {
		t.Fatal("queue did not drain")
	}
	q.add("fresh", 1)
	q.reset()
	if q.len() != 0 || q.has("fresh") {
		t.Fatal("queue reset retained a target")
	}
}
