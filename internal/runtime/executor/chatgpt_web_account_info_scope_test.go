package executor

import (
	"context"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"testing"
	"testing/synctest"
	"time"
)

func TestChatGPTWebAccountInfoTaskRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Do not start workers. The queue and the in-flight signal can be
		// inspected independently of providers, timers and network access.
		r := newChatGPTWebAccountInfoRuntime(nil, nil)
		defer r.close()
		e := &ChatGPTWebExecutor{accountInfo: r}
		active, retire := context.WithCancel(context.Background())
		defer retire()
		independent, stop := context.WithCancel(context.Background())
		defer stop()
		owner := e.AccountInfoTasksFor(active, 0)
		peer := e.AccountInfoTasksFor(independent, 0)
		targets := []chatgptwebauth.AccountInfoRefreshTarget{{Name: "a.json", AuthID: "a"}}
		queued, err := owner.StartAccountInfoRefreshTask(targets, true)
		if err != nil || queued.State != chatgptwebauth.AccountInfoTaskQueued {
			t.Fatalf("queue: %+v %v", queued, err)
		}
		if _, ok := peer.CancelAccountInfoRefreshTask(queued.ID); ok {
			t.Fatal("peer canceled a foreign task")
		}
		if _, ok := e.CancelAccountInfoRefreshTask(queued.ID); ok {
			t.Fatal("direct access canceled a scoped task")
		}
		direct, err := e.StartAccountInfoRefreshTask(targets, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := owner.CancelAccountInfoRefreshTask(direct.ID); ok {
			t.Fatal("scoped access canceled an independent task")
		}
		r.mu.Lock()
		ctx := r.tasks[queued.ID].ctx
		retire()
		if ctx.Err() == nil {
			r.mu.Unlock()
			t.Fatal("worker cancellation waited for the queue lock")
		}
		r.mu.Unlock()
		if _, ok := owner.AccountInfoRefreshTask(queued.ID); ok {
			t.Fatal("retired task still accessible")
		}
		if _, err := owner.StartAccountInfoRefreshTask(targets, true); err == nil {
			t.Fatal("retired scope started work")
		}
		synctest.Wait()
		r.mu.Lock()
		if work := r.queuedWorkLocked(); len(work) != 1 || work[0].taskID != direct.ID || r.taskReservations != 0 {
			r.mu.Unlock()
			t.Fatalf("queue after retirement: %+v", work)
		}
		r.mu.Unlock()
		if final, ok := e.CancelAccountInfoRefreshTask(direct.ID); !ok || final.State != chatgptwebauth.AccountInfoTaskCanceled {
			t.Fatalf("direct task: %+v", final)
		}
	})
}

func TestChatGPTWebAccountInfoTaskReadAtCapacity(t *testing.T) {
	r := newChatGPTWebAccountInfoRuntime(nil, nil)
	defer r.close()
	now := time.Unix(1, 0)
	r.now = func() time.Time { return now }
	complete := func() string {
		t.Helper()
		now = now.Add(time.Second)
		task, err := r.startTask([]chatgptwebauth.AccountInfoRefreshTarget{{Name: "absent.json"}}, true)
		if err != nil || task.CompletedAt == nil {
			t.Fatalf("complete missing target: %+v %v", task, err)
		}
		return task.ID
	}
	first := complete()
	for i := 1; i < chatGPTWebAccountInfoTaskMaxKept; i++ {
		complete()
	}
	if _, ok := r.task(first); !ok {
		t.Fatal("a read evicted a completed task")
	}
	latest := complete()
	if _, ok := r.task(first); ok {
		t.Fatal("admission did not evict the oldest completed result")
	}
	if _, ok := r.task(latest); !ok {
		t.Fatal("latest record unavailable")
	}
	now = now.Add(chatGPTWebAccountInfoTaskRetention + time.Second)
	if _, ok := r.cancelTask(latest); ok {
		t.Fatal("cancellation returned an expired result")
	}
}
