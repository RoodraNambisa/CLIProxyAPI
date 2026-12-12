package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestQuotaProviderScope(t *testing.T) {
	for _, tc := range []struct {
		code  string
		scope map[string]bool
		wide  bool
	}{
		{credentialQuotaErrorCode, nil, true},
		{credentialQuotaErrorCode, map[string]bool{"codex": true}, false},
		{credentialQuotaErrorCode, map[string]bool{"codex": false}, true},
		{"shared_quota_exhausted", nil, true},
		{"shared_quota_exhausted", map[string]bool{"codex": true}, false},
		{"usage_limit_reached", nil, false},
		{"usage_limit_reached", map[string]bool{"codex": false}, true},
		{"quota_exhausted", map[string]bool{"claude": false}, false},
		{"turn_rate_limit_exceeded", map[string]bool{"codex": false}, false},
		{"", map[string]bool{"codex": false}, false},
	} {
		t.Run(fmt.Sprint(tc.code, tc.scope), func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			m.SetConfig(&config.Config{ModelLevelCooling: tc.scope})
			captured := m.WithRoutingPolicySnapshot(t.Context())
			m.SetConfig(&config.Config{})
			if _, err := m.Register(t.Context(), &Auth{ID: "a", Provider: "codex"}); err != nil {
				t.Fatal(err)
			}
			delay := time.Hour
			m.MarkResult(captured, Result{AuthID: "a", Model: "one(high)", RetryAfter: &delay, Error: &Error{Code: tc.code, HTTPStatus: 429}})
			a, _ := m.GetByID("a")
			if blocked, _, until := isAuthBlockedForModel(a, "one", time.Now()); !blocked || time.Until(until) < 59*time.Minute {
				t.Fatal("retry-after not applied")
			}
			if blocked, _, _ := isAuthBlockedForModel(a, "other", time.Now()); blocked != tc.wide {
				t.Fatalf("scope %q", a.CooldownScope)
			}
		})
	}
}

func TestCredentialQuotaFixedScopeWins(t *testing.T) {
	for _, scope := range []string{"auth", "model"} {
		t.Run(scope, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			m.SetConfig(&config.Config{
				ModelLevelCooling:     map[string]bool{"codex": scope == "auth"},
				NoCooldownStatusCodes: []int{429},
				FixedErrorCooldowns:   []config.FixedErrorCooldownRule{{StatusCode: 429, Scope: scope, CooldownSeconds: 90}},
			})
			if _, err := m.Register(t.Context(), &Auth{ID: "a", Provider: "codex"}); err != nil {
				t.Fatal(err)
			}
			m.MarkResult(t.Context(), Result{AuthID: "a", Model: "one", Error: &Error{HTTPStatus: 429, Code: credentialQuotaErrorCode}})
			a, _ := m.GetByID("a")
			blocked, _, _ := isAuthBlockedForModel(a, "other", time.Now())
			if blocked != (scope == "auth") || !a.Quota.Exceeded || a.NextRetryAfter.Sub(a.UpdatedAt) != 90*time.Second {
				t.Fatalf("scope=%s blocked=%t quota=%+v deadline=%v", a.CooldownScope, blocked, a.Quota, a.NextRetryAfter)
			}
		})
	}
}

func TestTransientCooldownPolicy(t *testing.T) {
	retry := time.Second * 42
	for _, model := range []string{"", "example"} {
		for _, tc := range []struct {
			seconds, status, fixed, want int
			retry                        *time.Duration
			skip                         bool
		}{
			{0, 503, 0, 60, nil, false}, {5, 408, 0, 5, nil, false}, {7, 524, 0, 7, nil, false}, {7, 503, 0, 42, &retry, false},
			{-1, 502, 0, 0, &retry, false}, {5, 500, 0, 0, nil, true}, {-1, 504, 17, 17, &retry, true},
		} {
			m := NewManager(nil, nil, nil)
			cfg := &config.Config{TransientErrorCooldownSeconds: tc.seconds}
			if tc.skip {
				cfg.NoCooldownStatusCodes = []int{tc.status}
			}
			if tc.fixed != 0 {
				cfg.FixedErrorCooldowns = []config.FixedErrorCooldownRule{{StatusCode: tc.status, CooldownSeconds: tc.fixed}}
			}
			m.SetConfig(cfg)
			if _, err := m.Register(t.Context(), &Auth{ID: "a", Provider: "test"}); err != nil {
				t.Fatal(err)
			}
			m.MarkResult(t.Context(), Result{AuthID: "a", Model: model, Error: &Error{HTTPStatus: tc.status}, RetryAfter: tc.retry})
			a, _ := m.GetByID("a")
			blocked, _, until := isAuthBlockedForModel(a, model, time.Now())
			if blocked != (tc.want > 0) || blocked && until.Sub(a.UpdatedAt) != time.Duration(tc.want)*time.Second {
				t.Fatalf("model=%q %+v got %v", model, tc, until)
			}
		}
	}
}

func TestCooldownSidecar(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{AuthDir: dir, SaveCooldownStatus: true}
	original := &Auth{ID: "a.json", FileName: "a.json", Provider: "claude", Metadata: map[string]any{"email": "private@example.test", "access_token": "private-token"}}
	start := func() *Manager {
		m := NewManager(&lifecycleLoadStore{auths: []*Auth{original.Clone()}}, nil, nil)
		m.SetConfig(cfg)
		if err := m.Load(t.Context()); err != nil {
			t.Fatal(err)
		}
		return m
	}
	path := filepath.Join(dir, cooldownDir, cooldownName(original.ID))
	absent := func() {
		t.Helper()
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stale sidecar: %v", err)
		}
	}
	fail := func(m *Manager, model string) {
		delay := time.Hour
		m.MarkResult(t.Context(), Result{AuthID: original.ID, Model: model, RetryAfter: &delay, Error: &Error{HTTPStatus: 429, Message: "private-error"}})
	}
	m := start()
	absent()
	fail(m, "one")
	data, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(data), "private") || strings.Contains(string(data), "a.json") {
		t.Fatalf("unsafe record %s %v", data, err)
	}
	if stat, err := os.Stat(path); err != nil || stat.Mode().Perm() != 0600 {
		t.Fatal("unsafe permissions")
	}
	restored := start()
	a, _ := restored.GetByID(original.ID)
	if blocked, _, _ := isAuthBlockedForModel(a, "one(high)", time.Now()); !blocked || a.ModelStates["one"].Quota.StrikeCount != 1 {
		t.Fatal("model not restored")
	}
	if blocked, _, _ := isAuthBlockedForModel(a, "two", time.Now()); blocked {
		t.Fatal("sibling blocked")
	}
	restored.MarkResult(t.Context(), Result{AuthID: a.ID, Success: true, Model: "one"})
	absent()
	fail(restored, "")
	restored = start()
	a, _ = restored.GetByID(original.ID)
	if !hasActiveAuthWideCooldown(a, time.Now()) {
		t.Fatal("missing auth cooldown")
	}
	if err := restored.Delete(t.Context(), a.ID); err != nil {
		t.Fatal(err)
	}
	absent()
	for _, corrupt := range []bool{false, true} {
		payload := []byte("bad")
		if !corrupt {
			var record cooldownStatus
			if err := json.Unmarshal(data, &record); err != nil {
				t.Fatal(err)
			}
			record.Models["one"] = savedCooldown{Until: time.Now().Add(-time.Second)}
			payload, _ = json.Marshal(record)
		}
		if err := os.WriteFile(path, payload, 0600); err != nil {
			t.Fatal(err)
		}
		m = start()
		absent()
	}
	fail(m, "one")
	original.Metadata["email"] = "replacement@example.test"
	m = start()
	absent()
	fail(m, "one")
	original.Metadata["disabled"] = true
	m = start()
	a, _ = m.GetByID(original.ID)
	if !a.Disabled || a.Status != StatusDisabled {
		t.Fatal("restored over manual disable")
	}
	absent()
	original.Metadata["disabled"] = false
	cfg.SaveCooldownStatus = false
	fail(start(), "one")
	absent()
}

type executorScopeSignal struct{ error }

func (executorScopeSignal) ExecutionResultErrorCode() string { return "shared_quota_exhausted" }

func TestQuotaExecutorSignalPrecedence(t *testing.T) {
	direct := &Error{HTTPStatus: 429, Code: "turn_rate_limit_exceeded"}
	if err := executionResultError(nil, direct); !transientAffinityFailure(err) {
		t.Fatal("lost capacity signal")
	}
	outer := executorScopeSignal{direct}
	if err := executionResultError(nil, outer); err.Code != "shared_quota_exhausted" {
		t.Fatal("executor signal must take precedence")
	}
}
