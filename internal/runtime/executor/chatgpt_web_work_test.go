package executor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

func TestChatGPTWebDirectLoginStopsWithExecutor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, interrupted, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
		fake := &fakeChatGPTWebAuthService{}
		fake.loginFn = func(ctx context.Context, _ web.LoginInput) (*web.Credential, error) {
			if fake.loginCalls.Load() != 1 {
				return &web.Credential{}, nil
			}
			close(started)
			<-ctx.Done()
			close(interrupted)
			<-finish
			// A late success must not leave a closed executor.
			return &web.Credential{LifecycleState: web.LifecycleActive}, nil
		}
		e := &ChatGPTWebExecutor{authService: fake}
		parent, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			got, err := e.Login(parent, web.LoginInput{Email: "test@example.com"})
			if got != nil {
				t.Error("a late credential escaped the closed executor")
			}
			result <- err
		}()
		<-started
		stopped := make(chan struct{})
		go func() { _ = e.Close(); close(stopped) }()
		synctest.Wait()
		select {
		case <-interrupted:
		default:
			t.Error("close did not cancel a direct login")
		}
		select {
		case <-stopped:
			t.Error("close returned before login exited")
		default:
		}
		cancel()
		close(finish)
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Error("lost executor shutdown")
		}
		<-stopped
		if _, err := e.Login(t.Context(), web.LoginInput{}); !errors.Is(err, context.Canceled) || fake.loginCalls.Load() != 1 {
			t.Error("new login reached a closed executor")
		}
	})
}

func TestChatGPTWebLoginPreservesManagementGateUntilCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := web.LoginInput{Email: "test@example.com"}
		fake := &fakeChatGPTWebAuthService{loginFn: func(context.Context, web.LoginInput) (*web.Credential, error) {
			return &web.Credential{}, nil
		}}
		e := &ChatGPTWebExecutor{authService: fake}
		defer func() { _ = e.Close() }()
		ctx, release, err := e.BeginLoginOperation(t.Context(), input.Email)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if _, err = e.Login(ctx, input); err != nil {
			t.Fatal(err)
		}
		acquired := make(chan error, 1)
		go func() {
			_, done, err := e.BeginLoginOperation(t.Context(), input.Email)
			if done != nil {
				done()
			}
			acquired <- err
		}()
		synctest.Wait()
		select {
		case <-acquired:
			t.Fatal("login released the gate before persistence")
		default:
		}
		release()
		if err := <-acquired; err != nil {
			t.Fatal(err)
		}
	})
}

func TestChatGPTWebCanceledLoginNeverAcquiresFreeGate(t *testing.T) {
	e := &ChatGPTWebExecutor{}
	defer func() { _ = e.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 64 {
		op, release, err := e.BeginLoginOperation(ctx, "fixture@example.com")
		if release != nil {
			release()
		}
		if !errors.Is(err, context.Canceled) || op != nil || release != nil {
			t.Fatal("already canceled request was admitted to a free gate")
		}
	}
}

func TestChatGPTWebLoginReleaseIsIdempotentAcrossClose(t *testing.T) {
	e := &ChatGPTWebExecutor{}
	op, release, err := e.BeginLoginOperation(t.Context(), "fixture@example.com")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Close() }()
	<-op.Done()
	select {
	case <-done:
		t.Fatal("shutdown returned before release")
	default:
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(release)
	}
	wg.Wait()
	if errClose := <-done; errClose != nil {
		t.Fatal(errClose)
	}
	if _, unwanted, errNext := e.BeginLoginOperation(t.Context(), "fixture@example.com"); unwanted != nil || !errors.Is(errNext, context.Canceled) {
		t.Fatal("login admitted after shutdown")
	}
}

func TestChatGPTWebRefreshCancellationOnlyRetiresThatWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		service := &fakeChatGPTWebAuthService{refreshFn: func(_ context.Context, c web.Credential, _ string) (*web.Credential, error) {
			<-release
			return &c, nil
		}}
		e := &ChatGPTWebExecutor{authService: service}
		defer func() { _ = e.Close() }()
		auth := chatGPTWebTestAuth("shared-refresh")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const others = 48
		first, rest := make(chan error, 1), make(chan error, others)
		run := func(ctx context.Context, done chan<- error) {
			_, err, _ := e.refreshCredential(ctx, auth, false)
			done <- err
		}
		go run(ctx, first)
		synctest.Wait()
		for range others {
			go run(t.Context(), rest)
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Errorf("waiter error = %v", err)
		}
		if got := len(rest); got > 0 {
			t.Errorf("%d other waiters returned early", got)
		}
		close(release)
		for range others {
			if err := <-rest; err != nil {
				t.Fatal(err)
			}
		}
		if service.refreshCalls.Load() != 1 {
			t.Fatal("refresh ran more than once")
		}
	})
}

func BenchmarkWebRefreshAccounting(b *testing.B) {
	e := &ChatGPTWebExecutor{authService: &fakeChatGPTWebAuthService{refreshFn: func(_ context.Context, c web.Credential, _ string) (*web.Credential, error) { return &c, nil }}}
	defer func() { _ = e.Close() }()
	auth := chatGPTWebTestAuth("refresh-bench")
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err, _ := e.refreshCredential(ctx, auth, false); err != nil {
			b.Fatal(err)
		}
	}
}

func TestChatGPTWebWorkDrainSurvivesLastWaiterCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var work chatGPTWebWork
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		returned := make(chan error, 1)
		go func() {
			_, err := work.refresh(ctx, "example", false, func() chatGPTWebRefreshResult {
				<-release
				return chatGPTWebRefreshResult{}
			})
			returned <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := <-returned; !errors.Is(err, context.Canceled) {
			t.Errorf("waiter error = %v", err)
		}
		if stop := work.seal(); stop != nil {
			stop()
		}
		done := make(chan struct{})
		go func() { work.refreshes.Wait(); close(done) }()
		synctest.Wait()
		select {
		case <-done:
			t.Error("refresh drain ended before the operation")
		default:
		}
		close(release)
		<-done
		if _, err := work.refresh(t.Context(), "example", true, func() chatGPTWebRefreshResult { t.Error("late refresh ran"); return chatGPTWebRefreshResult{} }); !errors.Is(err, context.Canceled) {
			t.Fatal("late refresh was admitted")
		}
	})
}

func TestChatGPTWebWorkCoalescesRefreshRequestsAndRetiresPendingScans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var w chatGPTWebWork
		release := make(chan struct{})
		var scans []bool
		run := func(partial bool) { scans = append(scans, partial); <-release }
		w.scheduleReconcile(true, run)
		synctest.Wait()
		w.scheduleReconcile(true, run)
		w.scheduleReconcile(false, run)
		w.scheduleReconcile(true, run)
		release <- struct{}{}
		synctest.Wait()
		w.scheduleReconcile(false, run)
		if cancel := w.seal(); cancel != nil {
			cancel()
		}
		w.scheduleReconcile(true, run)
		close(release)
		w.relogins.Wait()
		if len(scans) != 2 || !scans[0] || scans[1] {
			t.Fatalf("expected a single follow-up full scan, got %v", scans)
		}
	})
}
