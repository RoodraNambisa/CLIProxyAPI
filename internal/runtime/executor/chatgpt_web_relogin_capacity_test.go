package executor

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestChatGPTWebServiceQueueUsesConfiguredCapacityOnce(t *testing.T) {
	workers := chatGPTWebBackgroundReloginConcurrency + 2
	m := auth.NewManager(nil, nil, nil)
	owner := NewChatGPTWebLoginCoordinator()
	e := NewChatGPTWebExecutorWithLoginCoordinator(&config.Config{
		ChatGPTWeb: config.ChatGPTWebConfig{AutoRelogin: true, AutoReloginWorkers: &workers},
	}, m, owner)
	defer func() { _ = e.Close() }()
	started, finish := make(chan struct{}, workers+1), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(finish) })
	fake := &fakeChatGPTWebAuthService{loginFn: func(ctx context.Context, input web.LoginInput) (*web.Credential, error) {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-finish:
		}
		c := input.Credential.Clone()
		c.LifecycleState = web.LifecycleActive
		return c, nil
	}}
	e.authService = fake
	for i := 0; i < workers+1; i++ {
		target := registerChatGPTWebPendingAuth(t, m, fmt.Sprintf("instance-%d", i))
		if !e.TriggerBackgroundRelogin(target) {
			t.Fatal("unable to enqueue")
		}
	}
	timeout := time.After(3 * time.Second)
	for i := 0; i < workers; i++ {
		select {
		case <-started:
		case <-timeout:
			t.Fatalf("configured=%d running=%d actual attempts=%d", workers, e.BackgroundReloginSnapshot().Running, fake.loginCalls.Load())
		}
	}
	if got := fake.loginCalls.Load(); int(got) != workers {
		t.Fatalf("started %d attempts for %d workers", got, workers)
	}
	once.Do(func() { close(finish) })
	waitForChatGPTWebCondition(t, 3*time.Second, func() bool {
		return int(fake.loginCalls.Load()) == workers+1 && e.BackgroundReloginSnapshot().Running == 0
	})
}
