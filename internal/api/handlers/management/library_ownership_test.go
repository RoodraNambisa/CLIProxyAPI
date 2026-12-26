package management

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const cleanupAllBody = `{"all":true,"confirm_delete_all_files":true,"concurrency":1}`

func cleanupOwnerFixture(t *testing.T, cleanup func(context.Context) error) (*coreauth.Manager, *coreauth.Auth) {
	t.Helper()
	m := coreauth.NewManager(nil, nil, nil)
	m.RegisterExecutor(&libraryTaskTestExecutor{
		accountInfoControllerTestExecutor: &accountInfoControllerTestExecutor{},
		cleanup: func(ctx context.Context, _ *coreauth.Auth, _ func(web.LibraryCleanupProgress)) (web.LibraryCleanupProgress, error) {
			return web.LibraryCleanupProgress{}, cleanup(ctx)
		},
	})
	a, err := m.Register(t.Context(), &coreauth.Auth{ID: "web.json", FileName: "web.json", Provider: web.Provider, Status: coreauth.StatusActive})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.CloseExecutors(); err != nil {
			t.Error(err)
		}
	})
	return m, a
}

func manualCleanup(t *testing.T, h *Handler) {
	t.Helper()
	c, w := newChatGPTWebAccountInfoRequest(http.MethodPost, cleanupAllBody)
	h.StartChatGPTWebLibraryCleanup(c)
	if w.Code != http.StatusAccepted {
		t.Fatalf("manual cleanup status %d", w.Code)
	}
}

func TestLibraryReadOnlyHandlerCannotStopSharedTasks(t *testing.T) {
	var calls atomic.Int32
	m, _ := cleanupOwnerFixture(t, func(context.Context) error { calls.Add(1); return nil })
	reader := &Handler{authManager: m}
	c, w := newChatGPTWebAccountInfoRequest(http.MethodGet, "")
	reader.GetChatGPTWebLibraryCleanup(c)
	if w.Code != http.StatusOK {
		t.Fatal(w.Code)
	}
	if err := reader.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	owner := &Handler{authManager: m}
	defer func() { _ = owner.Shutdown(t.Context()) }()
	manualCleanup(t, owner)
	<-m.LibraryCleanup().Done()
	if calls.Load() != 1 {
		t.Fatal("the remaining handler lost its cleanup gate")
	}
}

func TestLibraryObserverShutdownLeavesActiveJobAlone(t *testing.T) {
	entered, finish := make(chan struct{}), make(chan struct{})
	m, _ := cleanupOwnerFixture(t, func(ctx context.Context) error {
		close(entered)
		select {
		case <-finish:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	reader, owner := &Handler{authManager: m}, &Handler{authManager: m}
	defer func() { _ = owner.Shutdown(t.Context()) }()
	defer close(finish)
	manualCleanup(t, owner)
	<-entered
	c, _ := newChatGPTWebAccountInfoRequest(http.MethodGet, "")
	reader.GetChatGPTWebLibraryCleanup(c)
	if err := reader.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if task := m.LibraryCleanup().Snapshot(); task == nil || task.State != "running" {
		t.Fatal("viewer shutdown canceled a different handler's job")
	}
}

type cleanupBlockingBody struct {
	io.Reader
	before func()
	once   sync.Once
}

func (b *cleanupBlockingBody) Read(p []byte) (int, error) {
	b.once.Do(b.before)
	return b.Reader.Read(p)
}
func (*cleanupBlockingBody) Close() error { return nil }

func TestLibrarySubmissionPinsOwnerBeforeDecoding(t *testing.T) {
	for _, action := range []string{"manager", "return-to-manager", "store", "shutdown", "same-name", "http-cancel"} {
		t.Run(action, func(t *testing.T) {
			var called atomic.Bool
			onCall := func(context.Context) error { called.Store(true); return nil }
			old, selected := cleanupOwnerFixture(t, onCall)
			next, _ := cleanupOwnerFixture(t, onCall)
			h := &Handler{authManager: old}
			defer func() { _ = h.Shutdown(t.Context()) }()
			c, w := newChatGPTWebAccountInfoRequest(http.MethodPost, cleanupAllBody)
			c.Request.Body = &cleanupBlockingBody{Reader: strings.NewReader(cleanupAllBody), before: func() {
				switch action {
				case "manager":
					h.SetAuthManager(next)
				case "same-name":
					next, err := old.Update(coreauth.WithForceRuntimeReplacement(t.Context()), selected)
					if err != nil || next.RuntimeInstanceID() == selected.RuntimeInstanceID() {
						t.Fatal("fixture did not replace credential")
					}
				case "http-cancel":
					ctx, cancel := context.WithCancel(c.Request.Context())
					cancel()
					c.Request = c.Request.WithContext(ctx)
				case "return-to-manager":
					h.SetAuthManager(next)
					h.SetAuthManager(old)
				case "store":
					old.SetStore(nil)
				case "shutdown":
					ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
					defer cancel()
					if err := h.Shutdown(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal(err)
					}
				}
			}}
			h.StartChatGPTWebLibraryCleanup(c)
			for _, m := range []*coreauth.Manager{old, next} {
				if done := m.LibraryCleanup().Done(); done != nil {
					<-done
				}
			}
			if w.Code != http.StatusConflict && w.Code != http.StatusServiceUnavailable || called.Load() {
				t.Fatalf("stale request status=%d executed=%t", w.Code, called.Load())
			}
		})
	}
}

func TestLibrarySubmissionDetachesHTTPAndDrainsOnlyItsOwnWorker(t *testing.T) {
	entered, canceled, exit := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var release sync.Once
	resume := func() { release.Do(func() { close(exit) }) }
	m, _ := cleanupOwnerFixture(t, func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-exit
		return ctx.Err()
	})
	h := &Handler{authManager: m}
	defer func() { _ = h.Shutdown(t.Context()) }()
	defer resume()
	ctx, finishHTTP := context.WithCancel(t.Context())
	defer finishHTTP()
	c, w := newChatGPTWebAccountInfoRequest(http.MethodPost, cleanupAllBody)
	c.Request = c.Request.WithContext(ctx)
	h.StartChatGPTWebLibraryCleanup(c)
	if w.Code != http.StatusAccepted {
		t.Fatal(w.Code)
	}
	finishHTTP()
	select {
	case <-entered:
	case <-m.LibraryCleanup().Done():
		t.Fatal("job canceled with HTTP request")
	case <-time.After(3 * time.Second):
		t.Fatal("worker not started")
	}
	select {
	case <-canceled:
		t.Fatal("job shared request lifetime")
	default:
	}
	if err := h.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("did not wait for cleanup: %v", err)
	}
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not receive stop")
	}
	resume()
	if err := h.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-m.LibraryCleanup().Done():
	default:
		t.Fatal("second close did not join task")
	}
	if m.LibraryCleanup().Snapshot() != nil {
		t.Fatal("retired binding still exposes results")
	}
}

func TestLibraryRebindingStopsOnlyTheOriginalJob(t *testing.T) {
	for _, action := range []string{"manager", "store", "directory"} {
		t.Run(action, func(t *testing.T) {
			entered := make(chan struct{})
			first, _ := cleanupOwnerFixture(t, func(ctx context.Context) error { close(entered); <-ctx.Done(); return ctx.Err() })
			next, _ := cleanupOwnerFixture(t, func(context.Context) error { return nil })
			h := &Handler{authManager: first}
			defer func() { _ = h.Shutdown(t.Context()) }()
			manualCleanup(t, h)
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("not started")
			}
			done := first.LibraryCleanup().Done()
			switch action {
			case "manager":
				h.SetAuthManager(next)
			case "store":
				first.SetStore(nil)
			case "directory":
				h.SetConfig(&config.Config{AuthDir: t.TempDir()})
			}
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("old job still active")
			}
			if first.LibraryCleanup().Snapshot() != nil || next.LibraryCleanup().Snapshot() != nil {
				t.Fatal("retired work was published to a current binding")
			}
		})
	}
}

func TestCredentialRootInitializationAndReplacement(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir()}
	h := &Handler{settings: configurationStore{draft: cfg}}
	defer func() { _ = h.Shutdown(t.Context()) }()
	initial := h.routingSnapshot()
	view := h.credentialView()
	if view.config.AuthDir != cfg.AuthDir || view.binding.generation != initial.generation {
		t.Fatal("lazy initialization invalidated the routing reader")
	}
	if err := h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if view.binding.lifetime.Err() != nil {
		t.Fatal("same directory invalidated the binding")
	}
	if err := h.SetConfig(nil); err != nil {
		t.Fatal(err)
	}
	if view.binding.lifetime.Err() == nil {
		t.Fatal("removing the configuration retained old work")
	}
	empty := h.credentialView()
	if err := h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if empty.binding.lifetime.Err() == nil {
		t.Fatal("installing the first directory retained unconfigured work")
	}
}
