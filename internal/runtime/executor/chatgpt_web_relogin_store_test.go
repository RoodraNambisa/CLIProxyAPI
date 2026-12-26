package executor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestChatGPTWebReloginRejectsRetiredStore(t *testing.T) {
	e, m := webQueueFixture(t, NewChatGPTWebLoginCoordinator(), 1)
	old := registerChatGPTWebPendingAuth(t, m, "store-conditional")
	_, rev := m.CredentialStoreLifetime()
	stale := m.WithCredentialStoreRevision(t.Context(), rev)
	m.SetStore(nil)
	fake := successfulRelogin(nil)
	e.authService = fake
	_, accepted, err := e.ReloginCurrent(stale, old)
	if !errors.Is(err, auth.ErrCredentialStoreChanged) || accepted || fake.loginCalls.Load() != 0 {
		t.Fatalf("started provider or accepted stale scope, calls=%d accepted=%v err=%v", fake.loginCalls.Load(), accepted, err)
	}
}

func successfulRelogin(hook func(context.Context)) *fakeChatGPTWebAuthService {
	return &fakeChatGPTWebAuthService{loginFn: func(ctx context.Context, input web.LoginInput) (*web.Credential, error) {
		if hook != nil {
			hook(ctx)
		}
		c := input.Credential.Clone()
		c.LifecycleState = web.LifecycleActive
		return c, nil
	}}
}

func TestChatGPTWebReloginDropsSuccessAfterStoreReplacement(t *testing.T) {
	e, m := webQueueFixture(t, NewChatGPTWebLoginCoordinator(), 1)
	old := registerChatGPTWebPendingAuth(t, m, "store-late")
	started, finish := make(chan struct{}), make(chan struct{})
	e.authService = successfulRelogin(func(context.Context) { close(started); <-finish })
	done := make(chan error, 1)
	go func() { _, _, err := e.ReloginCurrent(t.Context(), old); done <- err }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(finish)
		t.Fatal("provider not reached")
	}
	m.SetStore(nil)
	close(finish)
	err := <-done
	latest, _ := m.GetByID(old.ID)
	if err == nil || latest == nil || latest.RuntimeInstallationID() != old.RuntimeInstallationID() || latest.LifecycleState() != auth.LifecycleStateReloginPending {
		t.Fatal("provider result escaped its original store")
	}
}

func TestChatGPTWebReloginSameAccountCannotJoinRetiredOperation(t *testing.T) {
	e, m := webQueueFixture(t, NewChatGPTWebLoginCoordinator(), 1)
	a := registerChatGPTWebPendingAuth(t, m, "renew-store")
	started, canceled, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var first atomic.Bool
	fake := successfulRelogin(func(ctx context.Context) {
		if first.CompareAndSwap(false, true) {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-resume
		}
	})
	e.authService = fake
	invoke := func() <-chan error {
		result := make(chan error, 1)
		go func() { _, _, err := e.ReloginCurrent(t.Context(), a); result <- err }()
		return result
	}
	original := invoke()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("not started")
	}
	m.SetStore(nil)
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("replacement did not interrupt provider")
	}
	current := invoke()
	waitForChatGPTWebReloginWaiters(t, e, a, 1)
	release()
	if err := <-original; !errors.Is(err, auth.ErrCredentialStoreChanged) {
		t.Fatalf("first caller: %v", err)
	}
	if err := <-current; err != nil {
		t.Fatalf("new caller: %v", err)
	}
	if fake.loginCalls.Load() != 2 {
		t.Fatal("joined obsolete work")
	}
}

func TestChatGPTWebReloginCanceledProviderHoldsQueueCapacityUntilExit(t *testing.T) {
	coordinator := NewChatGPTWebLoginCoordinator()
	e, m := webQueueFixture(t, coordinator, 1)
	a := registerChatGPTWebPendingAuth(t, m, "retiring-worker")
	started, canceled, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	e.authService = successfulRelogin(func(ctx context.Context) {
		close(started)
		<-ctx.Done()
		close(canceled)
		<-resume
	})
	if !e.TriggerBackgroundRelogin(a) {
		t.Fatal("not queued")
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("not started")
	}
	m.SetStore(nil)
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("old operation still running")
	}
	next, n := webQueueFixture(t, coordinator, 1)
	nextRan := make(chan struct{})
	next.authService = successfulRelogin(func(context.Context) { close(nextRan) })
	if !next.TriggerBackgroundRelogin(registerChatGPTWebPendingAuth(t, n, "other-account")) {
		t.Fatal("replacement not queued")
	}
	waitForChatGPTWebCondition(t, 3*time.Second, func() bool {
		q := next.backgroundQueue
		q.mu.Lock()
		defer q.mu.Unlock()
		for _, a := range q.active {
			if a.cancel != nil {
				return true
			}
		}
		return false
	})
	select {
	case <-nextRan:
		t.Fatal("overbooked a busy coordinator")
	default:
	}
	release()
	select {
	case <-nextRan:
	case <-time.After(3 * time.Second):
		t.Fatal("slot not returned")
	}
}

func TestChatGPTWebReloginStoreReplacementClearsDelayedRetries(t *testing.T) {
	e, m := webQueueFixture(t, NewChatGPTWebLoginCoordinator(), 1)
	a := registerChatGPTWebPendingAuth(t, m, "delayed-renewal")
	e.reloginBackoff = func(int) time.Duration { return time.Hour }
	var retry atomic.Bool
	success := successfulRelogin(nil)
	e.authService = &fakeChatGPTWebAuthService{loginFn: func(ctx context.Context, input web.LoginInput) (*web.Credential, error) {
		if retry.CompareAndSwap(false, true) {
			return nil, &web.AuthError{Code: "network_error", Retryable: true}
		}
		return success.loginFn(ctx, input)
	}}
	if !e.TriggerBackgroundRelogin(a) {
		t.Fatal("not queued")
	}
	waitForChatGPTWebCondition(t, 3*time.Second, func() bool { return e.BackgroundReloginSnapshot().Delayed == 1 })
	m.SetStore(nil)
	waitForChatGPTWebCondition(t, 3*time.Second, func() bool { return e.BackgroundReloginSnapshot().Delayed == 0 })
	if !e.TriggerBackgroundRelogin(a) {
		t.Fatal("previous queue prevented a new attempt")
	}
	waitForChatGPTWebCondition(t, 3*time.Second, func() bool { return e.BackgroundReloginSnapshot().Succeeded == 1 })
}

func TestChatGPTWebReloginCallbackCannotLoseStoreCondition(t *testing.T) {
	for _, mode := range []string{"single", "advanced"} {
		t.Run(mode, func(t *testing.T) {
			e, m := webQueueFixture(t, NewChatGPTWebLoginCoordinator(), 1)
			account := chatGPTWebPasskeyTestAuth(t, "callback", 1)
			if mode == "advanced" {
				account = chatGPTWebAdvancedSecurityTestAuth(t, "callback", 1, 1)
			}
			a, err := m.Register(auth.WithSkipPersist(t.Context()), account)
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			e.authService = &fakeChatGPTWebAuthService{loginFn: func(_ context.Context, input web.LoginInput) (*web.Credential, error) {
				m.SetStore(nil)
				// A provider can finish its journal with an independent, live context.
				// That does not grant it permission to mutate the replacement store.
				var err error
				if mode == "advanced" {
					update := web.CloneAdvancedAccountSecurityCredential(input.Credential.AdvancedAccountSecurity)
					update.Passkeys[0].Credential.SignCount++
					_, err = input.PersistAdvancedAccountSecurity(t.Context(), *update)
				} else {
					update := clonePasskeyTestCredential(input.Credential.WebAuthn)
					update.SignCount++
					_, err = input.PersistWebAuthn(t.Context(), update)
				}
				result <- err
				return nil, context.Canceled
			}}
			_, _, _ = e.ReloginCurrent(t.Context(), a)
			select {
			case err := <-result:
				if !errors.Is(err, auth.ErrCredentialStoreChanged) {
					t.Fatalf("late callback error: %v", err)
				}
			default:
				t.Fatal("provider callback missing")
			}
		})
	}
}
