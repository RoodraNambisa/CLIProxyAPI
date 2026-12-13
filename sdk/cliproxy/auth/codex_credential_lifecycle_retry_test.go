package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

func TestCodexRenewalRetryRetainsConfirmedTime(t *testing.T) {
	calls := 0
	m, initial := codexLifecycleFixture(t, func(_ context.Context, a *Auth) (*Auth, error) {
		calls++
		switch calls {
		case 1:
			a.Metadata["access_token"] = "fixture-installed"
			a.Metadata["refresh_token"] = "fixture-next-grant"
			a.Metadata["expired"] = time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339)
			a.Metadata["refresh_interval_seconds"] = 3600
		case 2:
			return nil, &Error{HTTPStatus: 503, Message: "private-fixture-error"}
		case 3:
			return nil, &codex.RefreshPreSendError{Stage: "connect"}
		case 4:
			return a, nil
		case 5:
			a.Metadata["access_token"] = "fixture-installed-again"
		}
		return a, nil
	})
	defer m.TrafficController().Close()
	verified, err := m.RefreshOAuthIfCurrent(t.Context(), initial)
	if err != nil {
		t.Fatal(err)
	}
	stamp := verified.CodexLifecycleAt(time.Now()).RenewalVerifiedAt
	if stamp.IsZero() {
		t.Fatal("missing successful installation")
	}
	current := verified
	for _, code := range []string{"refresh_failed", "refresh_pre_send", "refresh_no_new_access"} {
		before := current.CodexLifecycleAt(time.Now()).RefreshError
		if err = m.ForceRefreshOAuth(t.Context(), current); err == nil {
			t.Fatal("transient error treated as a successful refresh")
		}
		next, _ := m.GetByID(initial.ID)
		if next.installationID != verified.installationID || next.instanceState != verified.instanceState || next.CodexRefreshGrant() != verified.CodexRefreshGrant() {
			t.Fatal("failed attempt replaced the active grant")
		}
		status := next.CodexLifecycleAt(time.Now())
		if status.RenewalState != "retry_scheduled" || !status.RenewalVerified || !status.RenewalVerifiedAt.Equal(stamp) || status.RequiresSignIn ||
			status.RefreshError == nil || status.RefreshError.Code != code || status.NextRefreshAfter.IsZero() {
			t.Fatalf("missing retry or historical verification: %+v", status)
		}
		previous := current.CodexLifecycleAt(time.Now()).RefreshError
		if (before == nil) != (previous == nil) || previous != nil && *before != *previous {
			t.Fatal("mutated previously issued evidence")
		}
		// A routine check can still be scheduled after the explicit backoff ends.
		then := next.CodexLifecycleAt(status.NextRefreshAfter)
		if !then.NextRefreshAfter.After(status.NextRefreshAfter) || then.RenewalState != "renewal_verified" || !then.RenewalVerifiedAt.Equal(stamp) || then.RefreshError == nil {
			t.Fatal("ordinary future check was mistaken for the retry deadline", then)
		}
		current = next
	}
	restarted := time.Now().UTC()
	renewed, err := m.RefreshOAuthIfCurrent(t.Context(), current)
	if err != nil {
		t.Fatal(err)
	}
	status := renewed.CodexLifecycleAt(time.Now())
	if calls != 5 || !status.RenewalVerified || status.RenewalVerifiedAt.Before(restarted) || status.RefreshError != nil || status.RenewalState != "renewal_verified" {
		t.Fatal("subsequent renewal did not replace failure evidence", status)
	}
}

func TestCodexRenewalRetryDoesNotTransfer(t *testing.T) {
	for _, mode := range []string{"owner", "grant", "access", "new-instance", "store", "rejected", "unknown", "grant-only"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			m, initial := codexLifecycleFixture(t, func(_ context.Context, a *Auth) (*Auth, error) {
				calls++
				if calls == 1 {
					a.Metadata["access_token"] = "fixture-verified"
					return a, nil
				}
				if calls == 2 {
					return nil, errors.New("temporary fixture failure")
				}
				switch mode {
				case "rejected":
					return nil, &codex.RefreshRejectedError{Code: "invalid_grant"}
				case "unknown":
					return nil, &codex.RefreshOutcomeUnknownError{Stage: "transport"}
				case "grant-only":
					a.Metadata["refresh_token"] = "fixture-rotated-only"
					return a, nil
				}
				return nil, errors.New("unexpected call")
			})
			defer m.TrafficController().Close()
			renewed, err := m.RefreshOAuthIfCurrent(t.Context(), initial)
			if err != nil {
				t.Fatal(err)
			}
			if err = m.ForceRefreshOAuth(t.Context(), renewed); err == nil {
				t.Fatal("missing transient failure")
			}
			prior, _ := m.GetByID(initial.ID)
			if !prior.CodexLifecycleAt(time.Now()).RenewalVerified {
				t.Fatal("missing previous renewal")
			}
			switch mode {
			case "owner", "grant", "access":
				field := map[string]string{"owner": "user_id", "grant": "refresh_token", "access": "access_token"}[mode]
				changed, ok, errUpdate := m.MutateRuntimeMetadataIfCurrent(t.Context(), prior, func(a *Auth) { a.Metadata[field] = "fixture-replacement" })
				if errUpdate != nil || !ok || changed.installationID != prior.installationID {
					t.Fatal("expected an in-place edit", errUpdate)
				}
			case "new-instance":
				if _, err = m.Update(WithForceRuntimeReplacement(t.Context()), prior.Clone()); err != nil {
					t.Fatal(err)
				}
			case "store":
				m.SetStore(newResultPersistenceTestStore(1, 1))
			default:
				if err = m.ForceRefreshOAuth(t.Context(), prior); err == nil {
					t.Fatal("unexpected refresh success")
				}
			}
			current, _ := m.GetByID(initial.ID)
			s := current.CodexLifecycleAt(time.Now())
			if s.RenewalVerified || !s.RenewalVerifiedAt.IsZero() {
				t.Fatal("inherited a previous verification", s)
			}
			switch mode {
			case "rejected", "unknown":
				if !s.RequiresSignIn || s.RefreshError == nil || current.LifecycleRefreshable() {
					t.Fatal("lost terminal block")
				}
			case "grant-only":
				if current.CodexRefreshGrant() != "fixture-rotated-only" || s.RefreshError == nil || s.RefreshError.Code != "refresh_no_new_access" {
					t.Fatal("lost rotation or reported a new verification")
				}
			default:
				if s.RefreshError != nil || s.RenewalState != "awaiting_first_renewal" {
					t.Fatal("inherited old retry", s)
				}
			}
		})
	}
}

func TestCodexRenewalRetryConcurrentOwnerChange(t *testing.T) {
	for _, mode := range []string{"unchanged", "sdk-copy", "account", "grant", "sdk-account", "sdk-email", "sdk-subject", "store"} {
		t.Run(mode, func(t *testing.T) {
			started, finish := make(chan struct{}), make(chan struct{})
			m := NewManager(nil, nil, nil)
			defer m.TrafficController().Close()
			m.RegisterExecutor(&linkedCodexSourceTestExecutor{refresh: func(_ context.Context, a *Auth) (*Auth, error) {
				if authAccessToken(a) == "fixture-old" {
					a.Metadata["access_token"] = "fixture-installed"
					return a, nil
				}
				close(started)
				<-finish
				return nil, errors.New("temporary fixture failure")
			}})
			initial, err := m.Register(WithSkipPersist(t.Context()), &Auth{
				ID: "fixture.json", Provider: "codex",
				Storage:  &codex.CodexTokenStorage{AccessToken: "fixture-old", RefreshToken: "fixture-grant", AccountID: "fixture-owner", Email: "fixture@example.test"},
				Metadata: map[string]any{"type": "codex", "expired": time.Now().Add(time.Hour).UTC().Format(time.RFC3339)},
			})
			if err != nil {
				t.Fatal(err)
			}
			renewed, err := m.RefreshOAuthIfCurrent(t.Context(), initial)
			if err != nil {
				t.Fatal(err)
			}
			stamp := renewed.CodexLifecycleAt(time.Now()).RenewalVerifiedAt
			if stamp.IsZero() {
				t.Fatal("no confirmed installation")
			}
			done := make(chan struct{})
			go func() { defer close(done); m.refreshAuth(t.Context(), renewed.ID) }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				close(finish)
				t.Fatal("refresh did not start")
			}
			if mode == "store" {
				m.SetStore(newResultPersistenceTestStore(1, 1))
			} else if mode != "unchanged" {
				_, applied, errEdit := m.MutateRuntimeMetadataIfCurrent(t.Context(), renewed, func(a *Auth) {
					switch mode {
					case "account":
						a.Metadata["account_id"] = "different"
					case "grant":
						a.Metadata["refresh_token"] = "different"
					case "sdk-copy":
						detachCodexRefreshStorage(a)
					case "sdk-account":
						detachCodexRefreshStorage(a).AccountID = "different"
					case "sdk-email":
						detachCodexRefreshStorage(a).Email = "different@example.test"
					case "sdk-subject":
						detachCodexRefreshStorage(a).IDToken = "fixture-other-identity"
					}
				})
				if !applied || errEdit != nil {
					t.Errorf("owner update failed: %v", errEdit)
				}
			}
			close(finish)
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("refresh did not finish")
			}
			current, _ := m.GetByID(initial.ID)
			s := current.CodexLifecycleAt(time.Now())
			if mode == "unchanged" || mode == "sdk-copy" {
				if s.RenewalState != "retry_scheduled" || s.RefreshError == nil || !s.RenewalVerifiedAt.Equal(stamp) {
					t.Fatal("automatic retry discarded the confirmed installation", s)
				}
			} else if s.RenewalVerified || !s.RenewalVerifiedAt.IsZero() || s.RefreshError != nil {
				t.Fatalf("changed source inherited evidence or the late failure: verified=%t error=%v", s.RenewalVerified, s.RefreshError != nil)
			}
		})
	}
}
