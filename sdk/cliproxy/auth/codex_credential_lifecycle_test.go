package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

func codexLifecycleFixture(t *testing.T, refresh func(context.Context, *Auth) (*Auth, error)) (*Manager, *Auth) {
	t.Helper()
	m := NewManager(nil, nil, nil)
	m.RegisterExecutor(&linkedCodexSourceTestExecutor{refresh: refresh})
	a := linkedCodexSourceTestAuth("codex-lifecycle.json", "fixture-uid", "fake-access-old")
	a.Metadata["refresh_token"] = "fake-grant-old"
	a.Metadata["expired"] = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	a.Metadata["last_refresh"] = time.Now().UTC().Format(time.RFC3339)
	a.Metadata["renewal_verified"] = true
	a.Metadata["renewal_verified_at"] = "2000-01-01T00:00:00Z"
	a.Metadata["inference_verified"] = true
	a.LastRefreshedAt = time.Now()
	installed, err := m.Register(WithSkipPersist(t.Context()), a)
	if err != nil {
		t.Fatal(err)
	}
	return m, installed
}

func TestCodexRenewalEvidenceRequiresRealRefresh(t *testing.T) {
	for _, mode := range []string{"manual", "automatic", "linked", "no-op", "metadata-only", "past-expiry", "missing-expiry"} {
		t.Run(mode, func(t *testing.T) {
			m, a := codexLifecycleFixture(t, func(ctx context.Context, input *Auth) (*Auth, error) {
				switch mode {
				case "no-op":
					return input, nil
				case "metadata-only":
					input.Metadata["note"] = "changed"
					return input, nil
				case "missing-expiry":
					delete(input.Metadata, "expired")
				case "past-expiry":
					input.Metadata["expired"] = "2000-01-01T00:00:00Z"
				}
				input.Metadata["access_token"] = "fake-access-new"
				input.Metadata["refresh_token"] = "fake-grant-new"
				return input, nil
			})
			now := time.Now()
			initial := a.CodexLifecycleAt(now)
			if !initial.Adopted || initial.RecoveryStage != "loaded" || initial.RenewalState != "awaiting_first_renewal" || initial.RenewalVerified || !initial.RenewalVerifiedAt.IsZero() || initial.InferenceVerified {
				t.Fatal(initial)
			}
			switch mode {
			case "manual":
				if err := m.ForceRefreshOAuth(t.Context(), a); err != nil {
					t.Fatal(err)
				}
			case "linked":
				if _, err := m.RefreshLinkedCodexSource(t.Context(), a.ID, "fixture-uid", "fake-access-old", linkedCodexSourceIdentity(a)); err != nil {
					t.Fatal(err)
				}
			default:
				m.refreshAuth(t.Context(), a.ID)
			}
			current, _ := m.GetByID(a.ID)
			want := mode == "manual" || mode == "automatic" || mode == "linked"
			status := current.CodexLifecycleAt(now)
			if status.RenewalVerified != want || status.InferenceVerified || (status.RenewalState == "renewal_verified") != want || (status.RecoveryStage == "renewal_verified") != want {
				t.Fatalf("refresh: %+v", status)
			}
			if stamp := status.RenewalVerifiedAt; want && (stamp.Before(now) || stamp.After(time.Now()) || stamp.Location() != time.UTC) || !want && !stamp.IsZero() {
				t.Fatal("wrong renewal timestamp", stamp)
			}
			edited := current.Clone()
			edited.Metadata["priority"] = float64(20)
			edit, applied, err := m.UpdateIfCurrent(t.Context(), current, edited)
			if err != nil || !applied {
				t.Fatal(err, applied)
			}
			if after := edit.CodexLifecycleAt(now); after.RenewalVerified != want || !after.RenewalVerifiedAt.Equal(status.RenewalVerifiedAt) {
				t.Fatal("same-instance edit lost evidence")
			}
			edit.Metadata["refresh_token"] = "independent-grant"
			replaced, err := m.Update(t.Context(), edit)
			if err != nil {
				t.Fatal(err)
			}
			if replaced.CodexLifecycleAt(now).RenewalVerified {
				t.Fatal("new grant inherited renewal")
			}
		})
	}
}

func TestCodexRenewalFailureLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name               string
		failure            error
		state, code, stage string
		blocked            bool
	}{
		{"grant", &codex.RefreshRejectedError{Code: "invalid_grant"}, "sign_in_required", "invalid_grant", "response-status", true},
		{"client", &codex.RefreshRejectedError{Code: "invalid_client", HTTPStatus: 401}, "sign_in_required", "invalid_client", "response-status", true},
		{"invalidated", errors.New("refresh_token_invalidated: fake-sensitive"), "sign_in_required", "refresh_token_invalidated", "refresh", true},
		{"reused", &Error{Code: "refresh_token_reused", Message: "fake-sensitive", HTTPStatus: 401}, "sign_in_required", "refresh_token_reused", "refresh", true},
		{"legacy-json", errors.New(`token refresh failed with status 400: {"error":{"code":"invalid_grant","message":"fake-sensitive"}}`), "sign_in_required", "invalid_grant", "refresh", true},
		{"untrusted-description", errors.New("proxy reported an invalid_grant hint"), "retry_scheduled", "refresh_failed", "refresh", false},
		{"untrusted-status", &Error{HTTPStatus: 503, Message: "invalid_grant: fake-sensitive"}, "retry_scheduled", "refresh_failed", "refresh", false},
		{"legacy-401", &Error{HTTPStatus: 401, Message: "fake-sensitive"}, "retry_scheduled", "refresh_failed", "refresh", false},
		{"presend", &codex.RefreshPreSendError{Stage: "connect"}, "retry_scheduled", "refresh_pre_send", "connect", false},
		{"unknown", fmt.Errorf("fake-sensitive: %w", &codex.RefreshOutcomeUnknownError{Stage: "response-read"}), "refresh_outcome_unknown", "refresh_outcome_unknown", "response-read", true},
		{"unknown-unsafe-stage", &codex.RefreshOutcomeUnknownError{Stage: "fake-sensitive"}, "refresh_outcome_unknown", "refresh_outcome_unknown", "unknown", true},
		{"converted", &Error{Code: "refresh_outcome_unknown", Message: "fake-sensitive"}, "refresh_outcome_unknown", "refresh_outcome_unknown", "refresh", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			m, a := codexLifecycleFixture(t, func(_ context.Context, _ *Auth) (*Auth, error) {
				calls.Add(1)
				return nil, tc.failure
			})
			now := time.Now()
			m.refreshAuth(t.Context(), a.ID)
			current, _ := m.GetByID(a.ID)
			status := current.CodexLifecycleAt(now)
			if status.RenewalState != tc.state || status.RequiresSignIn != tc.blocked || status.RenewalVerified || status.InferenceVerified || status.RefreshError == nil || status.RefreshError.Code != tc.code || status.RefreshError.Stage != tc.stage || status.RefreshError.Message == "" {
				t.Fatalf("status=%+v failure=%+v", status, status.RefreshError)
			}
			raw, _ := json.Marshal(status)
			if strings.Contains(string(raw), "fake-") || current.LastError != nil || current.Disabled || !current.LifecycleSelectable() {
				t.Fatal("leaked raw error or disabled still-valid access")
			}
			if tc.name == "client" && (status.RefreshError.HTTPStatus != 401 || !strings.Contains(status.RefreshError.Message, "client")) {
				t.Fatal("missing client configuration diagnostic")
			}
			status.RefreshError.Code = "modified"
			if current.CodexLifecycleAt(now).RefreshError.Code != tc.code {
				t.Fatal("mutable evidence leaked to caller")
			}
			if !tc.blocked {
				if !current.NextRefreshAfter.After(now) || status.NextRefreshAfter.IsZero() || status.NextAction != "" {
					t.Fatal("missing retry")
				}
				return
			}
			if status.NextAction != "sign_in" || !current.NextRefreshAfter.IsZero() || current.LifecycleRefreshable() {
				t.Fatal("terminal grant scheduled again")
			}
			if tc.state == "sign_in_required" && current.CodexLifecycleAt(now.Add(2*time.Hour)).RenewalState != "expired_sign_in_required" {
				t.Fatal("expiry boundary was ignored")
			}
			if _, ok := nextRefreshCheckAt(now, current, time.Minute); ok {
				t.Fatal("blocked grant in refresh queue")
			}
			m.refreshAuth(t.Context(), a.ID)
			if err := m.ForceRefreshOAuth(t.Context(), a); err == nil {
				t.Fatal("stale manual refresh was accepted")
			}
			if _, err := m.RefreshLinkedCodexSource(t.Context(), a.ID, "fixture-uid", "fake-access-old", linkedCodexSourceIdentity(current)); err == nil {
				t.Fatal("linked refresh replayed")
			}
			if calls.Load() != 1 {
				t.Fatal("terminal grant replayed")
			}
			current.Metadata["access_token"] = "fake-access-new"
			reloaded, err := m.Update(t.Context(), current)
			if err != nil || reloaded.LifecycleRefreshable() {
				t.Fatal("access-only edit unblocked grant")
			}
			reloaded.Metadata["refresh_token"] = "fake-grant-new"
			replaced, err := m.Update(t.Context(), reloaded)
			if err != nil || !replaced.LifecycleRefreshable() || replaced.CodexLifecycleAt(now).RefreshError != nil {
				t.Fatal("fresh grant inherited rejection")
			}
		})
	}
}

func TestCodexRenewalRejectsStaleFailure(t *testing.T) {
	entered := make(chan struct{})
	m, a := codexLifecycleFixture(t, func(ctx context.Context, _ *Auth) (*Auth, error) {
		close(entered)
		<-ctx.Done()
		return nil, &codex.RefreshOutcomeUnknownError{Stage: "transport"}
	})
	done := make(chan error, 1)
	go func() { done <- m.ForceRefreshOAuth(t.Context(), a) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh not started")
	}
	newer := a.Clone()
	newer.Metadata["refresh_token"] = "fake-grant-new"
	if _, err := m.Update(WithForceRuntimeReplacement(t.Context()), newer); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("accepted stale refresh")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not finish")
	}
	latest, _ := m.GetByID(a.ID)
	if !latest.LifecycleRefreshable() || latest.CodexLifecycleAt(time.Now()).RefreshError != nil {
		t.Fatal("old outcome contaminated current grant")
	}
}

type codexRecoveryFailStore struct {
	*resultPersistenceTestStore
}

func (*codexRecoveryFailStore) Save(context.Context, *Auth) (string, error) {
	return "", NewSaveOutcomeError(SaveOutcomeRolledBack, errors.New("fake-sensitive-store-error"))
}

func TestCodexRenewalPinsStoreAndRequiresCommit(t *testing.T) {
	for _, mode := range []string{"manual", "automatic", "linked", "store-swap", "swap-failure"} {
		t.Run(mode, func(t *testing.T) {
			var m *Manager
			store := &codexRecoveryFailStore{newResultPersistenceTestStore(1, 1)}
			replacement := newResultPersistenceTestStore(1, 1)
			manager, auth := codexLifecycleFixture(t, func(ctx context.Context, a *Auth) (*Auth, error) {
				if bound, ok := codex.RefreshStoreBinding(ctx); !ok || bound != store {
					t.Error("wrong refresh journal source")
				}
				if strings.HasPrefix(mode, "swap") || mode == "store-swap" {
					m.SetStore(replacement)
					if mode == "swap-failure" {
						return nil, errors.New("fake-sensitive-refresh-error")
					}
				}
				a.Metadata["access_token"] = "fake-access-new"
				a.Metadata["refresh_token"] = "fake-grant-new"
				return a, nil
			})
			m = manager
			m.SetStore(store)
			switch mode {
			case "manual":
				if err := m.ForceRefreshOAuth(t.Context(), auth); err == nil {
					t.Fatal("manual refresh reported success without a commit")
				}
			case "linked":
				if _, err := m.RefreshLinkedCodexSource(t.Context(), auth.ID, "fixture-uid", "fake-access-old", linkedCodexSourceIdentity(auth)); err == nil {
					t.Fatal("linked refresh reported success without a commit")
				}
			default:
				m.refreshAuth(t.Context(), auth.ID)
			}
			current, _ := m.GetByID(auth.ID)
			status := current.CodexLifecycleAt(time.Now())
			if status.RenewalVerified || !status.RenewalVerifiedAt.IsZero() || current.LastError != nil || authAccessToken(current) != "fake-access-old" || replacement.saveCalls != 0 {
				t.Fatal("uncommitted refresh contaminated current credential")
			}
			if mode == "store-swap" || mode == "swap-failure" {
				if status.RefreshError != nil {
					t.Fatal("stored old failure in new store")
				}
				return
			}
			if status.RefreshError == nil || status.RefreshError.Code != "refresh_persist_failed" || status.RefreshError.Stage != "save" || status.RenewalState != "retry_scheduled" {
				t.Fatalf("wrong persistence evidence: %+v", status)
			}
		})
	}
}

func TestCodexRenewalQuotaAndDiskRead(t *testing.T) {
	now := time.Now()
	a := &Auth{Provider: "codex", Metadata: map[string]any{"access_token": "opaque", "expired": now.Add(-time.Minute).Format(time.RFC3339), "last_refresh": now.Format(time.RFC3339)}}
	status := a.CodexLifecycleAt(now)
	if status.Adopted || status.RenewalVerified || status.InferenceVerified || status.RenewalState != "expired_sign_in_required" {
		t.Fatalf("unproven disk state: %+v", status)
	}
	a.Metadata["refresh_token"] = "fixture"
	a.ModelStates = map[string]*ModelState{"model": {Quota: QuotaState{Exceeded: true, NextRecoverAt: now.Add(time.Minute)}}}
	m := NewManager(nil, nil, nil)
	a.ID = "quota.json"
	loaded, err := m.Register(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.CodexLifecycleAt(now).RecoveryStage != "quota_blocked" || loaded.CodexLifecycleAt(now.Add(2*time.Minute)).RecoveryStage != "loaded" {
		t.Fatal("quota block ignored or stale")
	}
}

func TestCodexRenewalEvidenceIsLocalToTheInstalledInstance(t *testing.T) {
	m, original := codexLifecycleFixture(t, func(_ context.Context, a *Auth) (*Auth, error) {
		a.Metadata["access_token"] = "fake-rotated"
		return a, nil
	})
	assertUnverified := func(a *Auth) {
		t.Helper()
		state := a.CodexLifecycleAt(time.Now())
		if state.RenewalVerified || !state.RenewalVerifiedAt.IsZero() || state.InferenceVerified {
			t.Fatalf("inherited verification: %+v", state)
		}
	}
	if err := m.ForceRefreshOAuth(t.Context(), original); err != nil {
		t.Fatal(err)
	}
	current, _ := m.GetByID(original.ID)
	if current.CodexLifecycleAt(time.Now()).RenewalVerifiedAt.IsZero() {
		t.Fatal("no renewal after successful installation")
	}
	// A custom store can return an Auth previously issued by a different manager.
	current.InferenceVerifiedAt = time.Now()
	store := newResultPersistenceTestStore(1, 1, current)
	other := NewManager(store, nil, nil)
	if err := other.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	loaded, ok := other.GetByID(current.ID)
	if !ok {
		t.Fatal("credential not loaded")
	}
	assertUnverified(loaded)
	if loaded.RuntimeInstanceID() == current.RuntimeInstanceID() || loaded.instanceState == current.instanceState {
		t.Fatal("managers share a credential runtime")
	}
	registered, err := NewManager(nil, nil, nil).Register(t.Context(), current.Clone())
	if err != nil {
		t.Fatal(err)
	}
	assertUnverified(registered)

	next, err := m.Update(WithForceRuntimeReplacement(t.Context()), current.Clone())
	if err != nil {
		t.Fatal(err)
	}
	assertUnverified(next)
	assertUnverified(current)
	injected := next.Clone()
	injected.Metadata["access_token"] = "fake-injected"
	updated, applied, err := m.UpdateRefreshedIfCurrent(t.Context(), next, injected)
	if err != nil || !applied {
		t.Fatal(err, applied)
	}
	assertUnverified(updated)
}

func TestCodexRenewalRecognizesSDKStorageWithoutRevivingClearedGrant(t *testing.T) {
	m := NewManager(nil, nil, nil)
	storage := &codex.CodexTokenStorage{AccessToken: "fixture-old", RefreshToken: "fixture-grant", Expire: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)}
	a := &Auth{ID: "storage.json", Provider: "codex", Storage: storage, Metadata: map[string]any{"type": "codex"}}
	m.RegisterExecutor(&linkedCodexSourceTestExecutor{refresh: func(ctx context.Context, a *Auth) (*Auth, error) {
		a.Metadata["access_token"] = "fixture-new"
		a.Metadata["expired"] = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		return a, nil
	}})
	loaded, err := m.Register(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	state := loaded.CodexLifecycleAt(time.Now())
	if !IsCodexOAuthCredential(loaded) || !state.AccessTokenExpiresAt.Before(time.Now()) || state.AccessTokenExpiresAt.IsZero() || state.RequiresSignIn || state.RenewalVerified {
		t.Fatal(state)
	}
	if err = m.ForceRefreshOAuth(t.Context(), loaded); err != nil {
		t.Fatal(err)
	}
	current, _ := m.GetByID(a.ID)
	if !current.CodexLifecycleAt(time.Now()).RenewalVerified {
		t.Fatal("successful SDK refresh was not recognized")
	}
	for _, key := range []string{"refresh_token", "refreshToken"} {
		disabled := loaded.Clone()
		disabled.Metadata[key] = ""
		if authHasRefreshCredential(disabled) || disabled.CodexRefreshGrant() != "" || !disabled.CodexLifecycleAt(time.Now()).RequiresSignIn {
			t.Fatal("cleared grant revived from storage", key)
		}
	}
}

func TestCodexRenewalRejectsInvalidCustomExecutorOutputBeforeCommit(t *testing.T) {
	for _, tc := range []struct {
		mode, stage string
	}{
		{"member", "identity"},
		{"workspace", "identity"},
		{"expired", "receipt-expired"},
		{"invalid", "response-decode"},
		{"empty", "response-decode"},
		{"failed", "transport"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			var calls atomic.Int32
			m, original := codexLifecycleFixture(t, func(_ context.Context, a *Auth) (*Auth, error) {
				calls.Add(1)
				a.Metadata["access_token"] = "new-access"
				switch tc.mode {
				case "member":
					a.Metadata["user_id"] = "another"
				case "workspace":
					a.Metadata["account_id"] = "another"
				case "expired":
					a.Metadata["expired"] = "2000-01-01T00:00:00Z"
				case "invalid":
					a.Metadata["access_token"] = "a b"
				case "empty":
					return nil, nil
				case "failed":
					return a, &codex.RefreshOutcomeUnknownError{Stage: "transport"}
				}
				return a, nil
			})
			if err := m.ForceRefreshOAuth(t.Context(), original); !codex.RefreshOutcomeUnknown(err) || codex.RefreshFailureStage(err) != tc.stage {
				t.Fatal("invalid result accepted", err)
			}
			current, _ := m.GetByID(original.ID)
			if err := m.ForceRefreshOAuth(t.Context(), current); err == nil || calls.Load() != 1 {
				t.Fatal("unusable rotation replayed")
			}
			s := current.CodexLifecycleAt(time.Now())
			if s.RenewalVerified || !s.RenewalVerifiedAt.IsZero() || authAccessToken(current) != authAccessToken(original) || current.LifecycleRefreshable() {
				t.Fatal("unsafe rotation escaped into runtime")
			}
		})
	}
}

func TestCodexRenewalStoreReplacementAndChangedSubjectClearTime(t *testing.T) {
	for _, mode := range []string{"store", "subject", "alias"} {
		t.Run(mode, func(t *testing.T) {
			m, original := codexLifecycleFixture(t, func(_ context.Context, a *Auth) (*Auth, error) {
				a.Metadata["access_token"] = "new-access"
				return a, nil
			})
			rotated, err := m.RefreshOAuthIfCurrent(t.Context(), original)
			if err != nil || rotated.CodexLifecycleAt(time.Now()).RenewalVerifiedAt.IsZero() {
				t.Fatal("missing first rotation", err)
			}
			if mode == "store" {
				m.SetStore(newResultPersistenceTestStore(1, 1))
			} else {
				edited := rotated.Clone()
				if mode == "subject" {
					edited.Metadata["sub"] = "changed"
				} else {
					edited.Metadata["idToken"] = "another"
				}
				if _, applied, errUpdate := m.UpdateIfCurrent(t.Context(), rotated, edited); errUpdate != nil || !applied {
					t.Fatal(errUpdate, applied)
				}
			}
			current, _ := m.GetByID(original.ID)
			if state := current.CodexLifecycleAt(time.Now()); state.RenewalVerified || !state.RenewalVerifiedAt.IsZero() {
				t.Fatal("stale success inherited")
			}
		})
	}
}

func TestCodexRenewalContextCannotVerifyAnotherInstance(t *testing.T) {
	var captured context.Context
	first, a := codexLifecycleFixture(t, func(ctx context.Context, input *Auth) (*Auth, error) {
		captured = context.WithoutCancel(ctx)
		input.Metadata["access_token"] = "fixture-rotated"
		return input, nil
	})
	if err := first.ForceRefreshOAuth(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	second, other := codexLifecycleFixture(t, nil)
	candidate := other.Clone()
	candidate.Metadata["access_token"] = "fixture-injected"
	if _, applied, err := second.UpdateRefreshedIfCurrent(captured, other, candidate); err != nil || applied {
		t.Fatalf("a context bound to a different manager was accepted: %v %v", applied, err)
	}
	after, _ := second.GetByID(other.ID)
	if after.CodexLifecycleAt(time.Now()).RenewalVerified || authAccessToken(after) != authAccessToken(other) {
		t.Fatal("second instance changed")
	}
}

func TestCodexRenewalAutomaticEmptyResultNeverInstallsInput(t *testing.T) {
	m, a := codexLifecycleFixture(t, func(_ context.Context, input *Auth) (*Auth, error) {
		input.Metadata["access_token"] = "fixture-discard"
		return nil, nil
	})
	m.refreshAuth(t.Context(), a.ID)
	after, _ := m.GetByID(a.ID)
	state := after.CodexLifecycleAt(time.Now())
	if state.RenewalState != codex.RefreshOutcomeUnknownCode || !state.RenewalVerifiedAt.IsZero() || authAccessToken(after) != authAccessToken(a) || after.LifecycleRefreshable() {
		t.Fatal("an ambiguous in-place result was installed", state)
	}
}

func TestCodexRenewalConcurrentIdentityEditDiscardsOutcome(t *testing.T) {
	for _, mode := range []string{"success", "failure"} {
		t.Run(mode, func(t *testing.T) {
			started, resume := make(chan struct{}), make(chan struct{})
			m, original := codexLifecycleFixture(t, func(_ context.Context, input *Auth) (*Auth, error) {
				close(started)
				<-resume
				if mode == "failure" {
					return nil, &codex.RefreshOutcomeUnknownError{Stage: "transport"}
				}
				input.Metadata["access_token"] = "fixture-for-previous-user"
				return input, nil
			})
			done := make(chan struct{})
			go func() { defer close(done); m.refreshAuth(t.Context(), original.ID) }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				close(resume)
				t.Fatal("renewal did not start")
			}
			_, changed, err := m.MutateRuntimeMetadataIfCurrent(t.Context(), original, func(current *Auth) {
				current.Metadata["user_id"] = "new-owner"
			})
			close(resume)
			<-done
			if err != nil || !changed {
				t.Fatal("concurrent edit failed", err)
			}
			current, _ := m.GetByID(original.ID)
			status := current.CodexLifecycleAt(time.Now())
			if current.Metadata["user_id"] != "new-owner" || authAccessToken(current) != authAccessToken(original) || status.RefreshError != nil || !status.RenewalVerifiedAt.IsZero() {
				t.Fatal("old exchange was attached to a different user")
			}
		})
	}
}

func TestCodexRenewalRejectsStaleOperatorBeforeSending(t *testing.T) {
	var calls atomic.Int32
	m, original := codexLifecycleFixture(t, func(_ context.Context, input *Auth) (*Auth, error) {
		calls.Add(1)
		return input, nil
	})
	_, changed, err := m.MutateRuntimeMetadataIfCurrent(t.Context(), original, func(current *Auth) {
		current.Metadata["sub"] = "another-subject"
	})
	if err != nil || !changed {
		t.Fatal(err, changed)
	}
	if err = m.ForceRefreshOAuth(t.Context(), original); !errors.Is(err, ErrVerificationConflict) || calls.Load() != 0 {
		t.Fatal("sent an outdated operator request", err)
	}
}
