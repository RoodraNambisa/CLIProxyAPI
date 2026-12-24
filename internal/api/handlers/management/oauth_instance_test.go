package management

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestOAuthSessionsStayWithManagementInstance(t *testing.T) {
	a := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, nil)
	b := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, nil)
	defer a.Shutdown(t.Context())
	defer b.Shutdown(t.Context())
	const state = "codex-recovery-unique"
	a.oauth.Register(state, "codex")
	if b.oauth.Cancel(state) {
		t.Fatal("peer cancelled another instance's login")
	}
	if _, err := b.SubmitOAuthCallback("codex", state, "unexpected", ""); !errors.Is(err, errOAuthSessionNotPending) {
		t.Fatal("peer accepted another instance's callback")
	}
	b.oauth.Register(state, "codex")
	if _, err := a.SubmitOAuthCallback("codex", state, "one", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := b.SubmitOAuthCallback("codex", state, "two", ""); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		h     *Handler
		value string
	}{{a, "one"}, {b, "two"}} {
		cb, ok := tc.h.oauth.waitCodeCallback(t.Context(), "", "codex", state)
		if !ok || cb.Code != tc.value {
			t.Fatal("callback routed across handlers")
		}
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if a.oauth.IsPending(state, "codex") || !b.oauth.IsPending(state, "codex") {
		t.Fatal("shutdown cancelled the wrong login")
	}
}

func TestDeviceLoginTiedToLifecycleAndOriginalStore(t *testing.T) {
	for _, mode := range []string{"cancel", "shutdown", "new-store", "new-manager", "new-dir"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			mgr := coreauth.NewManager(nil, nil, nil)
			h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: root}, mgr)
			defer h.Shutdown(t.Context())
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/login", nil)
			live := make(chan context.Context, 1)
			if !h.startDeviceLogin(c, "fixture", "devin", func(ctx context.Context) { live <- ctx; <-ctx.Done() }) {
				t.Fatal("no worker")
			}
			ctx := <-live
			switch mode {
			case "cancel":
				if !h.oauth.Cancel("fixture") {
					t.Fatal("cancel failed")
				}
			case "shutdown":
				if err := h.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
			case "new-store":
				mgr.SetStore(nil)
			case "new-manager":
				h.SetAuthManager(coreauth.NewManager(nil, nil, nil))
			case "new-dir":
				if err := h.SetConfig(&config.Config{AuthDir: t.TempDir()}); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("pending worker was not cancelled")
			}
			if mode != "shutdown" && mode != "cancel" {
				record := &coreauth.Auth{ID: "fixture.json", FileName: "fixture.json", Provider: "test", Metadata: map[string]any{"type": "test"}}
				if _, err := h.saveTokenRecord(context.WithoutCancel(ctx), record); err == nil {
					t.Fatal("late result installed in a different scope")
				}
				for _, dir := range []string{root, h.configuredAuthDirSnapshot()} {
					if _, err := os.Stat(filepath.Join(dir, record.ID)); !os.IsNotExist(err) {
						t.Fatal("stale login published a file")
					}
				}
			}
		})
	}
}
