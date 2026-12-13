package executor

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type codexRefreshTestTransport func(*http.Request) (*http.Response, error)

func (f codexRefreshTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func useCodexRefreshTransport(t *testing.T, rt codexRefreshTestTransport) {
	t.Helper()
	previous := http.DefaultTransport
	http.DefaultTransport = rt
	t.Cleanup(func() { http.DefaultTransport = previous })
}

func codexFixtureResponse(body string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func codexJournalCredential(id string) *cliproxyauth.Auth {
	return &cliproxyauth.Auth{
		ID: id, Provider: "codex", FileName: id, Status: cliproxyauth.StatusActive,
		Attributes: map[string]string{"header:User-Agent": "credential-client/0.153.0 (Linux; arm64)"},
		Metadata:   map[string]any{"access_token": "valid-access", "refresh_token": "original-grant", "expired": time.Now().UTC().Add(time.Hour).Format(time.RFC3339), "email": "fixture@example.invalid", "account_id": "fixture-account", "credential_uid": "fictional-uid", "refresh_interval_seconds": 7200},
	}
}

func TestCodexRefreshJournalManualAfterAutomaticAndLinked(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir(), AuthAutoRefreshWorkers: 1}
	var calls atomic.Int32
	useCodexRefreshTransport(t, func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		if req.Header.Get("User-Agent") != "credential-client/0.153.0 (Linux; arm64)" || req.Header.Get("Originator") != "credential-client" || req.Header.Get("Version") != "" {
			t.Error("software identity lost")
		}
		if errParse := req.ParseForm(); errParse != nil || req.PostForm.Get("refresh_token") != "original-grant" {
			t.Error("unexpected grant")
		}
		return nil, errors.New("secret-proxy-url")
	})
	newManager := func(id string) (*cliproxyauth.Manager, *cliproxyauth.Auth) {
		m := cliproxyauth.NewManager(nil, nil, nil)
		m.SetConfig(cfg)
		m.RegisterExecutor(NewCodexAutoExecutor(cfg))
		t.Cleanup(func() { m.StopAutoRefresh(); _ = m.CloseExecutors() })
		a, errRegister := m.Register(t.Context(), codexJournalCredential(id))
		if errRegister != nil {
			t.Fatal(errRegister)
		}
		return m, a
	}
	manager, initial := newManager("automatic.json")
	manager.StartAutoRefresh(t.Context(), time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for {
		current, ok := manager.GetByID(initial.ID)
		if !ok {
			t.Fatal("lost credential")
		}
		state := current.CodexLifecycleAt(time.Now())
		if state.RefreshError != nil {
			if state.RefreshError.Code != codexauth.RefreshOutcomeUnknownCode || state.RefreshError.Stage != "transport" || !state.RequiresSignIn || current.Unavailable || current.Disabled || !current.LifecycleSelectable() || current.Metadata["access_token"] != "valid-access" {
				t.Fatalf("invalid recovery state: %+v", state.RefreshError)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no automatic outcome, calls=%d", calls.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	manager.StopAutoRefresh()
	manual, expected := newManager("manual.json")
	if errForce := manual.ForceRefreshOAuth(t.Context(), expected); !codexauth.RefreshOutcomeUnknown(errForce) || strings.Contains(errForce.Error(), "secret") {
		t.Fatalf("manual refresh: %v", errForce)
	}
	linked, source := newManager("linked.json")
	candidate := source.Clone()
	candidate.Provider = "chatgpt-web"
	identity := cliproxyauth.ChatGPTWebCredentialReferenceValue(candidate)
	if _, errLinked := linked.RefreshLinkedCodexSource(t.Context(), source.ID, "fictional-uid", "valid-access", identity); !codexauth.RefreshOutcomeUnknown(errLinked) {
		t.Fatalf("linked refresh: %v", errLinked)
	}
	if calls.Load() != 1 {
		t.Fatalf("token endpoint calls=%d", calls.Load())
	}
}

func TestCodexRefreshJournalExecutorReusesReceiptWithoutMutatingInput(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir()}
	var calls atomic.Int32
	useCodexRefreshTransport(t, func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return codexFixtureResponse(`{"access_token":"replacement-access","refresh_token":"replacement-grant","expires_in":3600}`), nil
	})
	first := codexJournalCredential("credential.json")
	first.Metadata["refreshToken"] = "original-grant"
	delete(first.Metadata, "refresh_token")
	first.Metadata["accessToken"] = "valid-access"
	first.Metadata["id_token"] = "stored-id"
	first.Metadata["note"] = "preserve"
	storage := &codexauth.CodexTokenStorage{AccessToken: "valid-access", RefreshToken: "original-grant", IDToken: "stored-id"}
	first.Storage = storage
	fileStore := sdkauth.NewFileTokenStore()
	dir := t.TempDir()
	fileStore.SetBaseDir(dir)
	ctx := codexauth.WithRefreshStore(t.Context(), fileStore)
	rotated, errRefresh := NewCodexExecutor(cfg).Refresh(ctx, first)
	if errRefresh != nil {
		t.Fatal(errRefresh)
	}
	if rotated == first || rotated.Storage == first.Storage || first.Metadata["access_token"] != "valid-access" || storage.RefreshToken != "original-grant" {
		t.Fatal("mutated input snapshot")
	}
	for k, v := range map[string]string{"refresh_token": "replacement-grant", "refreshToken": "replacement-grant", "accessToken": "replacement-access", "id_token": "stored-id", "email": "fixture@example.invalid", "note": "preserve"} {
		if rotated.Metadata[k] != v {
			t.Fatalf("unexpected %s", k)
		}
	}
	if _, errStat := os.Stat(filepath.Join(cfg.AuthDir, ".codex-refresh")); !errors.Is(errStat, os.ErrNotExist) {
		t.Fatal("ignored store binding")
	}
	fromLogin := &cliproxyauth.Auth{ID: "login.json", Provider: "codex", Storage: storage}
	reused, errReuse := NewCodexAutoExecutor(cfg).Refresh(ctx, fromLogin)
	if errReuse != nil || reused.Metadata["access_token"] != "replacement-access" || reused.Metadata["last_refresh"] != rotated.Metadata["last_refresh"] || calls.Load() != 1 {
		t.Fatalf("receipt reuse: %v calls=%d", errReuse, calls.Load())
	}
}

func TestCodexRefreshJournalSkipsUnrelatedAndCanceledCredentials(t *testing.T) {
	dir := t.TempDir()
	exec := NewCodexExecutor(&config.Config{AuthDir: dir})
	useCodexRefreshTransport(t, func(*http.Request) (*http.Response, error) { t.Fatal("unexpected OAuth call"); return nil, nil })
	for _, auth := range []*cliproxyauth.Auth{
		{Provider: "codex", Metadata: map[string]any{"auth_mode": "agentIdentity", "task_id": "local"}},
		{Provider: "codex", Metadata: map[string]any{"access_token": "only"}},
		{Provider: "codex", Metadata: map[string]any{"refresh_token": ""}, Storage: &codexauth.CodexTokenStorage{RefreshToken: "stale"}},
		{Provider: "codex", Attributes: map[string]string{"api_key": "fixture"}, Metadata: map[string]any{"refresh_token": "not-oauth"}},
	} {
		if got, errRefresh := exec.Refresh(t.Context(), auth); got != auth || errRefresh != nil {
			t.Fatalf("unrelated auth changed: %v", errRefresh)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, errRefresh := exec.Refresh(ctx, codexJournalCredential("canceled.json")); !errors.Is(errRefresh, context.Canceled) {
		t.Fatalf("cancellation: %v", errRefresh)
	}
	if _, errStat := os.Stat(filepath.Join(dir, ".codex-refresh")); !errors.Is(errStat, os.ErrNotExist) {
		t.Fatal("created unnecessary claims")
	}
}

func TestCodexRefreshJournalRejectsWrongIdentityAndExpiredJWT(t *testing.T) {
	for _, tc := range []struct{ name, claims, stage string }{
		{"wrong_account", `{"https://api.openai.com/auth":{"chatgpt_account_id":"other-account"}}`, "identity"},
		{"expired", `{"exp":1000}`, "receipt-expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{AuthDir: t.TempDir()}
			calls := 0
			useCodexRefreshTransport(t, func(*http.Request) (*http.Response, error) {
				calls++
				return codexFixtureResponse(`{"access_token":"e30.` + base64.RawURLEncoding.EncodeToString([]byte(tc.claims)) + `.fake","refresh_token":"rotated","expires_in":3600}`), nil
			})
			original := codexJournalCredential("identity.json")
			for range 2 {
				got, errRefresh := NewCodexExecutor(cfg).Refresh(t.Context(), original)
				if got != nil || !codexauth.RefreshOutcomeUnknown(errRefresh) || codexauth.RefreshFailureStage(errRefresh) != tc.stage || original.Metadata["access_token"] != "valid-access" {
					t.Fatalf("unsafe adoption: %v", errRefresh)
				}
			}
			if calls != 1 {
				t.Fatalf("replayed grant %d times", calls)
			}
		})
	}
}

// Use two distinct flight scopes over the same backing directory, as two
// processes would. The observer must only read after the first lost claim.
type codexJournalObserver struct {
	codexauth.RefreshJournal
	claims atomic.Int32
	reads  atomic.Int32
}

func (j *codexJournalObserver) RefreshClaim(ctx context.Context, key string) (bool, error) {
	j.claims.Add(1)
	return j.RefreshJournal.RefreshClaim(ctx, key)
}

func (j *codexJournalObserver) RefreshRead(ctx context.Context, key string) ([]byte, error) {
	j.reads.Add(1)
	return j.RefreshJournal.RefreshRead(ctx, key)
}

type codexJournalPeerStore struct {
	*sdkauth.FileTokenStore
	observer *codexJournalObserver
}

func (s *codexJournalPeerStore) RefreshJournalFor(*cliproxyauth.Auth) (codexauth.RefreshJournal, error) {
	return s.observer, nil
}

func TestCodexRefreshJournalPendingPeerReadOnlyAdoption(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{AuthDir: dir}
	store := &codexJournalPeerStore{
		FileTokenStore: sdkauth.NewFileTokenStore(),
		observer:       &codexJournalObserver{RefreshJournal: &codexauth.FileRefreshJournal{Dir: dir}},
	}
	store.SetBaseDir(dir)
	manager := cliproxyauth.NewManager(store, nil, nil)
	manager.SetConfig(cfg)
	exec := NewCodexAutoExecutor(cfg)
	manager.RegisterExecutor(exec)
	t.Cleanup(func() { _ = manager.CloseExecutors() })
	original, err := manager.Register(t.Context(), codexJournalCredential("observer.json"))
	if err != nil {
		t.Fatal(err)
	}

	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	useCodexRefreshTransport(t, func(*http.Request) (*http.Response, error) {
		if calls.Add(1) != 1 {
			return nil, errors.New("unexpected replay")
		}
		close(entered)
		<-release
		return codexFixtureResponse(`{"access_token":"new-access","refresh_token":"new-grant","expires_in":3600}`), nil
	})
	owner := &codexauth.FileRefreshJournal{Dir: dir}
	done := make(chan error, 1)
	go func() {
		_, errOwner := exec.Refresh(codexauth.WithRefreshJournal(t.Context(), owner), original.Clone())
		done <- errOwner
	}()
	released := false
	defer func() {
		if !released {
			close(release)
			<-done
		}
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("owner did not start")
	}
	for range 2 {
		current, _ := manager.GetByID(original.ID)
		errRefresh := manager.ForceRefreshOAuth(t.Context(), current)
		if !codexauth.RefreshOutcomeUnknown(errRefresh) || codexauth.RefreshFailureStage(errRefresh) != "pending" {
			t.Fatal("expected an unresolved claim", errRefresh)
		}
		current, _ = manager.GetByID(original.ID)
		status := current.CodexLifecycleAt(time.Now())
		if !status.RequiresSignIn || current.LifecycleRefreshable() || status.RenewalVerified || !status.RenewalVerifiedAt.IsZero() {
			t.Fatal("pending rotation treated as successful", status)
		}
	}
	close(release)
	released = true
	if errOwner := <-done; errOwner != nil {
		t.Fatal(errOwner)
	}
	current, _ := manager.GetByID(original.ID)
	before := time.Now()
	if errAdopt := manager.ForceRefreshOAuth(t.Context(), current); errAdopt != nil {
		t.Fatal(errAdopt)
	}
	installed, _ := manager.GetByID(original.ID)
	state := installed.CodexLifecycleAt(time.Now())
	if !state.RenewalVerified || state.RenewalVerifiedAt.Before(before) || !installed.LifecycleRefreshable() || state.RefreshError != nil ||
		installed.Metadata["access_token"] != "new-access" || installed.Metadata["refresh_token"] != "new-grant" {
		t.Fatal("completed peer receipt not installed", state)
	}
	if calls.Load() != 1 || store.observer.claims.Load() != 1 || store.observer.reads.Load() < 3 {
		t.Fatalf("exchanges=%d claims=%d reads=%d", calls.Load(), store.observer.claims.Load(), store.observer.reads.Load())
	}
}
