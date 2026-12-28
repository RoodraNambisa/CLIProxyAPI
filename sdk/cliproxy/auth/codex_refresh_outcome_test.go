package auth

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

type codexLocalGrantExecutor struct{ *linkedCodexSourceTestExecutor }

func (*codexLocalGrantExecutor) RequiresCodexRefreshGrant() {}

func TestCodexAccessOnlySkipsRefreshQueue(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	var calls atomic.Int32
	m, a := codexLifecycleFixture(t, nil)
	m.RegisterExecutor(&codexLocalGrantExecutor{&linkedCodexSourceTestExecutor{refresh: func(_ context.Context, a *Auth) (*Auth, error) { calls.Add(1); return a, nil }}})
	defer m.TrafficController().Close()
	loop := newAuthAutoRefreshLoop(m, time.Second, 1)
	for _, mode := range []string{"valid", "expired", "cleared", "alias", "storage"} {
		t.Run(mode, func(t *testing.T) {
			item := a.Clone()
			delete(item.Metadata, "refresh_token")
			item.Metadata["refresh_interval_seconds"] = 60
			item.LastRefreshedAt = now.Add(-time.Hour)
			if mode != "valid" {
				item.Metadata["expired"] = now.Add(-time.Minute).Format(time.RFC3339)
			}
			if mode == "alias" {
				item.Metadata["refreshToken"] = "fixture-grant"
			}
			if mode == "storage" || mode == "cleared" {
				item.Storage = &codex.CodexTokenStorage{RefreshToken: "fixture-grant"}
				if mode == "cleared" {
					item.Metadata["refresh_token"] = ""
				}
			}
			current, err := m.Update(WithSkipPersist(t.Context()), item)
			if err != nil {
				t.Fatal(err)
			}
			loop.rebuild(now)
			_, queued := loop.index[current.ID]
			_, due := nextRefreshCheckAt(now, current, time.Second)
			refreshable := mode == "alias" || mode == "storage"
			if queued != refreshable || due != refreshable || m.shouldRefresh(current, now) != refreshable {
				t.Fatal("queue, deadline and refresh eligibility disagree")
			}
			if refreshable {
				return
			}
			if _, marked := m.markRefreshPending(current.ID, now); marked {
				t.Fatal("unrefreshable credential marked pending")
			}
			if err = m.ForceRefreshOAuth(t.Context(), current); !errors.Is(err, ErrOAuthRefreshUnsupported) {
				t.Fatal("unexpected manual refresh", err)
			}
			after, _ := m.GetByID(current.ID)
			state := after.CodexLifecycleAt(now)
			if calls.Load() != 0 || !after.LifecycleSelectable() || state.RequiresSignIn != (mode != "valid") || !state.NextRefreshAfter.IsZero() ||
				after.RuntimeInstanceID() != current.RuntimeInstanceID() || !after.LastRefreshedAt.Equal(current.LastRefreshedAt) {
				t.Fatal("access-only credential changed or scheduled")
			}
		})
	}
}

type codexFixtureLead struct{}

func (codexFixtureLead) RefreshLead() *time.Duration {
	lead := time.Hour
	return &lead
}

func TestCodexScheduleMatchesFutureChecks(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	m, a := codexLifecycleFixture(t, nil)
	defer m.TrafficController().Close()
	a.LastRefreshedAt = now
	a.Metadata["refresh_interval_seconds"] = 3600
	a.Metadata["expired"] = now.Add(24 * time.Hour).Format(time.RFC3339)
	for _, tc := range []struct {
		name  string
		delay time.Duration
		edit  func(*Auth)
	}{
		{"interval", time.Hour, func(*Auth) {}},
		{"metadata", time.Hour, func(x *Auth) { x.LastRefreshedAt = time.Time{}; x.Metadata["last_refresh"] = now.Format(time.RFC3339) }},
		{"near-expiry", 30 * time.Minute, func(x *Auth) { x.Metadata["expired"] = now.Add(90 * time.Minute).Format(time.RFC3339) }},
		{"provider", 23 * time.Hour, func(x *Auth) { delete(x.Metadata, "refresh_interval_seconds"); x.Runtime = codexFixtureLead{} }},
		{"grant-only", 0, func(x *Auth) {
			delete(x.Metadata, "access_token")
			x.Metadata["expired"] = now.Add(90 * time.Minute).Format(time.RFC3339)
		}},
		{"backoff", 2 * time.Hour, func(x *Auth) { x.NextRefreshAfter = now.Add(2 * time.Hour) }},
		{"due", 0, func(x *Auth) {
			x.LastRefreshedAt = now.Add(-2 * time.Hour)
			x.Metadata["last_refresh"] = x.LastRefreshedAt.Format(time.RFC3339)
		}},
		{"newer persisted value", time.Hour, func(x *Auth) {
			x.LastRefreshedAt = now.Add(-2 * time.Hour)
			x.Metadata["last_refresh"] = now.Format(time.RFC3339)
		}},
		{"expired", 0, func(x *Auth) { x.Metadata["expired"] = now.Add(-time.Second).Format(time.RFC3339) }},
		{"disabled", 0, func(x *Auth) { x.Disabled = true; x.NextRefreshAfter = now.Add(time.Hour) }},
		{"dynamic", 0, func(x *Auth) { x.Runtime = testRefreshEvaluator{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := a.Clone()
			tc.edit(item)
			previous := item.NextRefreshAfter
			scheduled, ok := nextRefreshCheckAt(now, item, time.Second)
			actual := item.CodexLifecycleAt(now).NextRefreshAfter
			if actual != item.CodexLifecycleAt(now).NextRefreshAfter || item.NextRefreshAfter != previous {
				t.Fatal("diagnostics mutated scheduling")
			}
			if tc.name == "grant-only" && (!ok || !scheduled.Equal(now)) {
				t.Fatal("stale expiry postponed missing access token")
			}
			if tc.delay == 0 {
				if !actual.IsZero() {
					t.Fatal("invented a future check", actual)
				}
			} else if !ok || !actual.Equal(scheduled) || !scheduled.Equal(now.Add(tc.delay)) {
				t.Fatalf("display=%v scheduler=%v expected=%v", actual, scheduled, now.Add(tc.delay))
			}
		})
	}
}

func TestCodexRefreshResultSavesOnlyRotatedGrant(t *testing.T) {
	for _, mode := range []string{"manual", "automatic", "linked", "canceled", "expired", "missing", "invalid"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			m, original := codexLifecycleFixture(t, func(_ context.Context, a *Auth) (*Auth, error) {
				a.Metadata["refresh_token"] = "fixture-rotated"
				a.Metadata["note"] = "unrelated"
				a.Metadata["last_refresh"] = "2099-01-01T00:00:00Z"
				a.Metadata["expired"] = "2099-01-01T00:00:00Z"
				switch mode {
				case "expired":
					a.Metadata["access_token"] = "expired-access"
					a.Metadata["expired"] = "2000-01-01T00:00:00Z"
				case "missing":
					delete(a.Metadata, "access_token")
				case "invalid":
					a.Metadata["access_token"] = "fake access"
				case "canceled":
					cancel()
				}
				return a, nil
			})
			defer m.TrafficController().Close()
			switch mode {
			case "automatic":
				job, ok := m.markRefreshPending(original.ID, time.Now())
				if !ok {
					t.Fatal("no pending job")
				}
				m.refreshAuthJob(ctx, job)
			case "linked":
				token, err := m.RefreshLinkedCodexSource(ctx, original.ID, "fixture-uid", authAccessToken(original), linkedCodexSourceIdentity(original))
				if err == nil || token.AccessToken != "" {
					t.Fatal("ineffective refresh exposed a linked token")
				}
			default:
				if err := m.ForceRefreshOAuth(ctx, original); !errors.Is(err, errCodexNoNewAccess) {
					t.Fatal("missing failure", err)
				}
			}
			current, _ := m.GetByID(original.ID)
			state := current.CodexLifecycleAt(time.Now())
			if current.CodexRefreshGrant() != "fixture-rotated" || current.Metadata["note"] != nil || !current.LastRefreshedAt.Equal(original.LastRefreshedAt) ||
				state.RenewalVerified || state.RequiresSignIn || state.RenewalState != "retry_scheduled" || state.RefreshError == nil || state.RefreshError.Code != "refresh_no_new_access" {
				t.Fatalf("invalid rotation evidence: %+v", state)
			}
			for _, key := range []string{"credential_uid", "access_token", "expired", "last_refresh"} {
				if original.Metadata[key] != current.Metadata[key] {
					t.Fatal("rotation changed", key)
				}
			}
			if err := m.ForceRefreshOAuth(t.Context(), original); !errors.Is(err, ErrVerificationConflict) {
				t.Fatal("accepted a stale grant", err)
			}
		})
	}
}

func TestCodexRefreshResultRejectsUnsafeGrantChanges(t *testing.T) {
	for _, mode := range []string{"wrong-uid", "wrong-account", "invalid-grant", "conflict", "swapped", "failed-store"} {
		t.Run(mode, func(t *testing.T) {
			var manager *Manager
			replacement := newResultPersistenceTestStore(1, 1)
			m, original := codexLifecycleFixture(t, func(_ context.Context, a *Auth) (*Auth, error) {
				a.Metadata["refresh_token"] = "fixture-rotated"
				switch mode {
				case "wrong-uid":
					a.Metadata["credential_uid"] = "other"
				case "wrong-account":
					a.Metadata["account_id"] = "other"
				case "invalid-grant":
					a.Metadata["refresh_token"] = " fixture-rotated "
				case "conflict":
					a.Metadata["refreshToken"] = "fixture-conflict"
				case "swapped":
					manager.SetStore(replacement)
				}
				return a, nil
			})
			defer m.TrafficController().Close()
			manager = m
			if mode == "failed-store" {
				m.SetStore(&codexRecoveryFailStore{newResultPersistenceTestStore(1, 1)})
			}
			var err error
			if mode == "wrong-uid" {
				_, err = m.RefreshLinkedCodexSource(t.Context(), original.ID, "fixture-uid", authAccessToken(original), linkedCodexSourceIdentity(original))
				assertLinkedCodexSourceErrorCode(t, err, "source_auth_replaced")
			} else {
				err = m.ForceRefreshOAuth(t.Context(), original)
			}
			if err == nil {
				t.Fatal("unsafe rotation succeeded")
			}
			current, _ := m.GetByID(original.ID)
			state := current.CodexLifecycleAt(time.Now())
			if current.CodexRefreshGrant() != original.CodexRefreshGrant() || current.Metadata["credential_uid"] != "fixture-uid" || state.RenewalVerified || replacement.saveCalls != 0 {
				t.Fatal("unsafe rotation changed credential")
			}
			switch mode {
			case "swapped":
				if state.RefreshError != nil {
					t.Fatal("failure leaked across stores")
				}
			case "failed-store":
				if state.RefreshError == nil || state.RefreshError.Code != "refresh_persist_failed" {
					t.Fatal("missing persistence failure")
				}
			default:
				if !state.RequiresSignIn || state.RefreshError == nil || state.RefreshError.Code != codex.RefreshOutcomeUnknownCode {
					t.Fatal("ambiguous result permitted replay")
				}
			}
		})
	}
}

func TestCodexRefreshResultIsolatesSDKStorage(t *testing.T) {
	for _, mode := range []string{"storage", "alias", "failed", "different-owner"} {
		t.Run(mode, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			defer m.TrafficController().Close()
			storage := &codex.CodexTokenStorage{
				AccessToken: "access-original", RefreshToken: "grant-original", AccountID: "fixture-account",
				Metadata: map[string]any{"refresh_token": "grant-original", "note": "original"},
			}
			source := &Auth{ID: "fixture-storage.json", Provider: "codex", Storage: storage, Metadata: map[string]any{"type": "codex"}}
			if mode == "alias" {
				source.Metadata["refresh_token"] = "grant-original"
				source.Metadata["refreshToken"] = "grant-original"
			}
			m.RegisterExecutor(&linkedCodexSourceTestExecutor{refresh: func(_ context.Context, a *Auth) (*Auth, error) {
				s := a.Storage.(*codex.CodexTokenStorage)
				s.Metadata["note"] = "changed by plugin"
				if mode == "alias" {
					a.Metadata["refreshToken"] = "grant-replacement"
				} else {
					s.RefreshToken = "grant-replacement"
				}
				if mode == "different-owner" {
					s.AccountID = "other"
				}
				if mode == "failed" {
					return a, errors.New("failed plugin")
				}
				return a, nil
			}})
			original, err := m.Register(WithSkipPersist(t.Context()), source)
			if err != nil {
				t.Fatal(err)
			}
			if err = m.ForceRefreshOAuth(t.Context(), original); err == nil {
				t.Fatal("storage change reported access renewal")
			}
			current, _ := m.GetByID(original.ID)
			updated := current.Storage.(*codex.CodexTokenStorage)
			want := "grant-replacement"
			if mode == "failed" || mode == "different-owner" {
				want = "grant-original"
			}
			if storage.RefreshToken != "grant-original" || storage.Metadata["note"] != "original" || updated.Metadata["note"] != "original" ||
				current.CodexRefreshGrant() != want || updated.RefreshToken != want || updated.Metadata["refresh_token"] != want ||
				updated.AccountID != "fixture-account" || mode == "alias" && current.Metadata["refreshToken"] != want {
				t.Fatal("SDK state was overwritten or grant lost")
			}
		})
	}
}

func TestCodexRefreshResultDoesNotOverwriteConcurrentReplacement(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	m, a := codexLifecycleFixture(t, func(ctx context.Context, x *Auth) (*Auth, error) {
		close(entered)
		select {
		case <-ctx.Done():
		case <-release:
		}
		x.Metadata["refresh_token"] = "stale-rotation"
		return x, nil
	})
	defer m.TrafficController().Close()
	done := make(chan error, 1)
	go func() { done <- m.ForceRefreshOAuth(t.Context(), a) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("refresh never started")
	}
	replacement := a.Clone()
	replacement.Metadata["refresh_token"] = "replacement-grant"
	_, err := m.Update(WithForceRuntimeReplacement(t.Context()), replacement)
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err == nil {
			t.Fatal("stale rotation succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not release the credential")
	}
	current, _ := m.GetByID(a.ID)
	if current.CodexRefreshGrant() != "replacement-grant" || current.CodexLifecycleAt(time.Now()).RefreshError != nil {
		t.Fatal("stale outcome contaminated replacement")
	}
}

func TestCodexSDKRefreshWithoutLocalGrant(t *testing.T) {
	for _, mode := range []string{"external", "access-only", "unchanged", "executor-replaced"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			m := NewManager(nil, nil, nil)
			defer m.TrafficController().Close()
			var calls atomic.Int32
			exec := &linkedCodexSourceTestExecutor{refresh: func(_ context.Context, a *Auth) (*Auth, error) {
				calls.Add(1)
				a.Metadata["note"] = "from SDK"
				if mode != "unchanged" {
					a.Metadata["access_token"] = "fixture-from-sdk"
					a.Metadata["expired"] = now.Add(time.Hour).Format(time.RFC3339)
				}
				return a, nil
			}}
			m.RegisterExecutor(exec)
			item := &Auth{ID: "sdk-source", Provider: "codex", LastRefreshedAt: now.Add(-time.Hour), Metadata: map[string]any{"type": "codex", "refresh_interval_seconds": 300}}
			if mode != "external" {
				item.Metadata["access_token"] = "previous-access"
				item.Metadata["expired"] = now.Add(-time.Minute).Format(time.RFC3339)
			}
			original, err := m.Register(WithSkipPersist(t.Context()), item)
			if err != nil {
				t.Fatal(err)
			}
			loop := newAuthAutoRefreshLoop(m, time.Second, 1)
			loop.rebuild(now)
			if !m.shouldRefresh(original, now) || loop.index[item.ID] == nil {
				t.Fatal("SDK refresh was not scheduled")
			}
			loop.handleDue(t.Context(), now)
			select {
			case job := <-loop.jobs:
				if mode == "executor-replaced" {
					m.RegisterExecutor(&codexLocalGrantExecutor{exec})
				}
				m.refreshAuthJob(t.Context(), job)
			default:
				t.Fatal("due SDK refresh was not dispatched")
			}
			current, _ := m.GetByID(item.ID)
			switch mode {
			case "executor-replaced":
				if calls.Load() != 0 || !current.NextRefreshAfter.IsZero() || !current.LastRefreshedAt.Equal(original.LastRefreshedAt) {
					t.Fatal("stale job ran against a grant-bound replacement")
				}
			case "unchanged":
				loop.rebuild(time.Now())
				if calls.Load() != 1 || current.Metadata["note"] != nil || !current.LastRefreshedAt.Equal(original.LastRefreshedAt) ||
					!current.NextRefreshAfter.After(time.Now()) || len(loop.popDue(time.Now())) != 0 {
					t.Fatal("ineffective SDK refresh was installed or immediately requeued")
				}
			default:
				if calls.Load() != 1 || current.Metadata["access_token"] != "fixture-from-sdk" || !current.LastRefreshedAt.After(original.LastRefreshedAt) ||
					current.CodexLifecycleAt(now).RenewalVerified {
					t.Fatal("external SDK refresh was lost or credited as a grant renewal")
				}
			}
		})
	}
}

func TestCodexSDKRefreshReschedulesAfterExecutorChange(t *testing.T) {
	m := NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	now := time.Now().UTC()
	a, err := m.Register(WithSkipPersist(t.Context()), &Auth{ID: "fixture-switch", Provider: "codex", Metadata: map[string]any{"access_token": "fixture-old", "refresh_interval_seconds": 60}})
	if err != nil {
		t.Fatal(err)
	}
	loop := newAuthAutoRefreshLoop(m, time.Second, 1)
	m.mu.Lock()
	m.refresh.loop = loop
	m.mu.Unlock()
	loop.rebuild(now)
	for _, local := range []bool{false, true, false} {
		exec := &linkedCodexSourceTestExecutor{}
		if local {
			m.RegisterExecutor(&codexLocalGrantExecutor{exec})
		} else {
			m.RegisterExecutor(exec)
		}
		loop.applyDirty(now)
		if queued := loop.index[a.ID] != nil; queued == local {
			t.Fatalf("scheduler retained the previous grant requirement: local=%v queued=%v", local, queued)
		}
	}
	m.UnregisterExecutor("codex")
	loop.applyDirty(now)
	if loop.index[a.ID] != nil {
		t.Fatal("unregistered SDK executor left a grantless job")
	}
}
