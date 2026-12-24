package management

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestOAuthHandoffIsOneShotWithoutCallbackFiles(t *testing.T) {
	for _, p := range []string{"anthropic", "codex", "antigravity", "devin", "google-ultra"} {
		t.Run(p, func(t *testing.T) {
			dir := t.TempDir()
			h := NewLoginHandler(&config.Config{AuthDir: dir}, nil)
			defer h.ShutdownLogins(t.Context())
			const state = "fixture-handoff"
			h.oauth.Register(state, p)
			var accepted atomic.Int32
			var wg sync.WaitGroup
			for range 12 {
				wg.Go(func() {
					_, err := h.SubmitOAuthCallback(p, state, "example", "")
					if err == nil {
						accepted.Add(1)
					} else if !errors.Is(err, errOAuthSessionNotPending) {
						t.Error("unexpected callback failure")
					}
				})
			}
			wg.Wait()
			if accepted.Load() != 1 {
				t.Errorf("accepted %d submissions", accepted.Load())
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Errorf("callback files %d", len(entries))
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			cb, ok := h.oauth.waitCodeCallback(ctx, dir, p, state)
			if !ok || cb.Code != "example" {
				t.Fatal("callback not delivered")
			}
			if !h.oauth.Cancel(state) {
				t.Error("claim must still permit cancellation before save")
			}
		})
	}
}

func TestOAuthHandoffDropsUnconsumedCallbackOnCancel(t *testing.T) {
	dir := t.TempDir()
	h := NewLoginHandler(&config.Config{AuthDir: dir}, nil)
	defer h.ShutdownLogins(t.Context())
	const state = "fixture-cancel"
	h.oauth.Register(state, "codex")
	if _, err := h.SubmitOAuthCallback("codex", state, "example", ""); err != nil {
		t.Fatal(err)
	}
	h.oauth.Cancel(state)
	if list, err := os.ReadDir(dir); err != nil || len(list) > 0 {
		t.Fatal("canceled callback left a file")
	}
	if _, ok := h.oauth.waitCodeCallback(t.Context(), dir, "codex", state); ok {
		t.Fatal("canceled callback reached a worker")
	}
}

func TestOAuthHandoffRetiredReaderCannotClaimReplacement(t *testing.T) {
	const state = "session-reuse"
	s := newOAuthSessionStore(time.Minute)
	s.Register(state, "anthropic")
	old, _ := s.Get(state)
	s.Complete(state)
	s.Register(state, "anthropic")
	if err := s.deliver(state, "anthropic", old.callback, oauthCallback{Code: "stale", State: state}); !errors.Is(err, errOAuthSessionNotPending) {
		t.Fatal("old reader claimed new session")
	}
	if err := s.submitCallback("anthropic", state, "new", ""); err != nil {
		t.Fatal(err)
	}
	cb, ok := s.waitCodeCallback(t.Context(), "", "anthropic", state)
	if !ok || cb.Code != "new" {
		t.Fatal("wrong generation")
	}
}
