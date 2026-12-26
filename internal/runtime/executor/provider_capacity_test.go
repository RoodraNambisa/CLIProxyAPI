package executor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func webQueueFixture(t *testing.T, coordinator *ChatGPTWebLoginCoordinator, workers int) (*ChatGPTWebExecutor, *auth.Manager) {
	t.Helper()
	manager := auth.NewManager(nil, nil, nil)
	cfg := &config.Config{ChatGPTWeb: config.ChatGPTWebConfig{AutoRelogin: true, AutoReloginWorkers: &workers}}
	e := NewChatGPTWebExecutorWithLoginCoordinator(cfg, manager, coordinator)
	t.Cleanup(func() { _ = e.Close() })
	return e, manager
}
func TestLoginCapacityFollowsService(t *testing.T) {
	owner := NewChatGPTWebLoginCoordinator()
	first, m := webQueueFixture(t, owner, 2)
	second, _ := webQueueFixture(t, NewChatGPTWebLoginCoordinator(), 1)
	if first.relogins.direct == second.relogins.direct {
		t.Error("direct background slots shared by different owners")
	}
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	defer close(release)
	first.authService = &fakeChatGPTWebAuthService{loginFn: func(ctx context.Context, input web.LoginInput) (*web.Credential, error) {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		next := *input.Credential
		next.LifecycleState = web.LifecycleActive
		return &next, nil
	}}
	for i := range 2 {
		a := registerChatGPTWebPendingAuth(t, m, "queue-owner-"+strconv.Itoa(i))
		if !first.TriggerBackgroundRelogin(a) {
			t.Fatal("queue did not accept task")
		}
	}
	for i := range 2 {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("second service reduced the first queue to %d", i)
		}
	}
}
func TestMetaRefreshesAreIndependentAcrossRuntimes(t *testing.T) {
	var a, b SessionRuntime
	defer a.Close()
	defer b.Close()
	entered := make(chan struct{}, 2)
	resume := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-resume:
		case <-r.Context().Done():
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"api_key": "LLM|local-fixture"})
	}))
	defer server.Close()
	t.Setenv("META_MINT_URL", server.URL)
	results := make(chan error, 2)
	defer func() {
		close(resume)
		for range 2 {
			if err := <-results; err != nil {
				t.Error(err)
			}
		}
	}()
	// Identical descriptors are deliberate. Each service owns the HTTP client
	// and lifecycle of the refresh it is waiting on.
	for _, runtime := range []*SessionRuntime{&a, &b} {
		go func() {
			e := runtime.Meta(&config.Config{})
			_, err := e.Refresh(t.Context(), &auth.Auth{ID: "same", Provider: "meta", Metadata: map[string]any{"dca_token": "dca:local-test"}})
			results <- err
		}()
	}
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for range 2 {
		select {
		case <-entered:
		case <-timer.C:
			t.Errorf("a different service joined the first refresh")
			return
		}
	}
}
func TestLoginCapacitySharedOnlyWithinCoordinator(t *testing.T) {
	coordinator := NewChatGPTWebLoginCoordinator()
	previous, _ := webQueueFixture(t, coordinator, 1)
	current, _ := webQueueFixture(t, coordinator, 2)
	if previous.relogins.direct != current.relogins.direct || previous.backgroundQueue.capacity != current.backgroundQueue.capacity {
		t.Fatal("replacement did not share service capacity")
	}
	if err := previous.Close(); err != nil {
		t.Fatal(err)
	}
	previous.backgroundQueue.setConfig(true, 1, 2)
	g := current.backgroundQueue.capacity
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.limit != 2 {
		t.Fatal("retired queue resized the new generation")
	}
}
