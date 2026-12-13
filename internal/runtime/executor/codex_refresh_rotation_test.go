package executor

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCodexRefreshJournalGrantOnlySurvivesDisconnectAndReload(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	useCodexRefreshTransport(t, func(req *http.Request) (*http.Response, error) {
		if err := req.ParseForm(); err != nil {
			return nil, err
		}
		grant := req.PostForm.Get("refresh_token")
		switch calls.Add(1) {
		case 1:
			if grant != "original-grant" {
				return nil, errors.New("wrong initial grant")
			}
			cancel()
			return codexFixtureResponse(`{"access_token":"valid-access","refresh_token":"rotated-grant","expires_in":3600}`), nil
		case 2:
			if grant != "rotated-grant" {
				return nil, errors.New("stale grant replayed")
			}
			return codexFixtureResponse(`{"access_token":"replacement-access","refresh_token":"final-grant","expires_in":3600}`), nil
		default:
			return nil, errors.New("unexpected exchange")
		}
	})
	newManager := func() *cliproxyauth.Manager {
		store := sdkauth.NewFileTokenStore()
		store.SetBaseDir(cfg.AuthDir)
		m := cliproxyauth.NewManager(store, nil, nil)
		m.SetConfig(cfg)
		m.RegisterExecutor(NewCodexAutoExecutor(cfg))
		t.Cleanup(func() {
			if err := m.CloseExecutors(); err != nil {
				t.Error(err)
			}
			m.TrafficController().Close()
		})
		return m
	}
	first := newManager()
	source := codexJournalCredential("rotation.json")
	source.Metadata["type"] = "codex"
	source.Metadata["refreshToken"] = "original-grant"
	source.Metadata["last_refresh"] = "2020-01-01T00:00:00Z"
	source.Metadata["expired"] = "2020-02-01T00:00:00Z"
	initial, err := first.Register(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	if err = first.ForceRefreshOAuth(ctx, initial); err == nil || calls.Load() != 1 {
		t.Fatal("ineffective renewal reported success or replayed")
	}
	current, _ := first.GetByID(initial.ID)
	state := current.CodexLifecycleAt(time.Now())
	if current.CodexRefreshGrant() != "rotated-grant" || state.RenewalVerified || state.RefreshError == nil || state.RefreshError.Code != "refresh_no_new_access" {
		t.Fatalf("wrong rotation evidence: %+v", state)
	}

	restarted := newManager()
	if err = restarted.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	saved, ok := restarted.GetByID(initial.ID)
	if !ok || saved.CodexRefreshGrant() != "rotated-grant" || saved.Metadata["refreshToken"] != "rotated-grant" {
		t.Fatal("rotated grant not persisted")
	}
	for _, key := range []string{"last_refresh", "expired", "access_token", "credential_uid"} {
		if saved.Metadata[key] != source.Metadata[key] {
			t.Fatal("grant-only change modified", key)
		}
	}
	recovered, err := restarted.RefreshOAuthIfCurrent(t.Context(), saved)
	if err != nil || calls.Load() != 2 || recovered.CodexRefreshGrant() != "final-grant" ||
		recovered.Metadata["access_token"] != "replacement-access" || !recovered.CodexLifecycleAt(time.Now()).RenewalVerified {
		t.Fatal("next refresh failed to use the persisted grant", err)
	}
}
