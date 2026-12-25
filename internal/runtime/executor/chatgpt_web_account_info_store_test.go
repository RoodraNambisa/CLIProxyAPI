package executor

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A target can retain the same in-memory instance while the store changes.
// Simulate acquisition completing after retirement and verify the mutation
// barrier rejects a delayed write even when cancellation is already detached.
func TestChatGPTWebAccountInfoCallStoreRetirement(t *testing.T) {
	m := cliproxyauth.NewManagerWithIsolatedModels(nil, nil, nil)
	auth, err := m.Register(cliproxyauth.WithSkipPersist(t.Context()), chatGPTWebTestAuth("web-store"))
	if err != nil {
		t.Fatal(err)
	}
	r := newChatGPTWebAccountInfoRuntime(&ChatGPTWebExecutor{manager: m}, nil)
	defer r.close()
	work := chatGPTWebAccountInfoWork{target: chatgptwebauth.AccountInfoRefreshTarget{AuthID: auth.ID, AuthInstanceID: auth.RuntimeInstanceID()}, force: true}
	r.mu.Lock()
	work.epoch = r.currentAuthEpochLocked(work.target)
	call, owner, _ := r.acquireOrCreateAccountInfoCallLocked(work)
	r.mu.Unlock()
	if call == nil || !owner {
		t.Fatal("call was not created")
	}
	defer r.wg.Done()
	defer call.cancel()
	persist, cancel := r.persistenceContext(call.ctx)
	defer cancel()
	m.SetStore(nil)
	if accountInfoCallSatisfiesWork(call, work) {
		t.Error("a fresh task could join a previous store's call")
	}
	mutated := false
	_, current, err := m.MutateRuntimeMetadataIfCurrent(context.WithoutCancel(persist), auth, func(*cliproxyauth.Auth) { mutated = true })
	if mutated || current || !errors.Is(err, cliproxyauth.ErrCredentialStoreChanged) {
		t.Errorf("late metadata reached replacement store: mutated=%v current=%v err=%v", mutated, current, err)
	}
}

// The scheduler can be exercised without an HTTP stack, a login worker or an
// executor. Delay an acquisition until after a new store begins serving work.
type accountInfoTestSource struct {
	entered chan context.Context
	respond chan struct{}
}

func (*accountInfoTestSource) acquisitionTimeout() time.Duration { return time.Minute }
func (*accountInfoTestSource) cachedChatGPTWebAccountInfoOutcomeForInstance(string, string) (chatGPTWebAccountInfoOutcome, bool) {
	return chatGPTWebAccountInfoOutcome{}, false
}
func (s *accountInfoTestSource) refreshChatGPTWebAccountInfoForInstance(ctx context.Context, _ string, _ string, _ bool) chatGPTWebAccountInfoOutcome {
	s.entered <- ctx
	select {
	case <-s.respond:
	case <-ctx.Done():
	}
	// An acquisition can still report success during cancellation.
	return chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultUpdated}
}

func TestChatGPTWebAccountInfoCallSharesOnlyWithinStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := cliproxyauth.NewManagerWithIsolatedModels(nil, nil, nil)
		source := &accountInfoTestSource{entered: make(chan context.Context, 3), respond: make(chan struct{})}
		r := newAccountInfoScheduler(accountInfoAccess{directory: m, source: source}, nil)
		defer r.close()
		work := chatGPTWebAccountInfoWork{target: chatgptwebauth.AccountInfoRefreshTarget{AuthID: "web"}, force: true}
		start := func() <-chan chatGPTWebAccountInfoOutcome {
			result := make(chan chatGPTWebAccountInfoOutcome, 1)
			go func() { result <- r.execute(work) }()
			return result
		}
		first, second := start(), start()
		synctest.Wait()
		if len(source.entered) != 1 {
			t.Fatal("same-store work was not merged")
		}
		previous := <-source.entered
		m.SetStore(nil)
		next := start()
		synctest.Wait()
		if previous.Err() == nil || len(source.entered) != 1 {
			t.Fatal("replacement did not create a separate acquisition")
		}
		if (<-source.entered).Err() != nil {
			t.Fatal("replacement call inherited cancellation")
		}
		close(source.respond)
		if (<-first).status != chatgptwebauth.AccountInfoResultCanceled || (<-second).status != chatgptwebauth.AccountInfoResultCanceled {
			t.Fatal("store retirement was recorded as a successful refresh")
		}
		if result := <-next; result.status != chatgptwebauth.AccountInfoResultUpdated {
			t.Fatalf("new call = %+v", result)
		}
	})
}
