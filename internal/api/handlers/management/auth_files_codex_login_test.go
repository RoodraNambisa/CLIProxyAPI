package management

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func completeFixtureLogin(t *testing.T, h *Handler, target bool, bundle *codex.CodexAuthBundle) gin.H {
	t.Helper()
	exchange := func(context.Context, string, *codex.PKCECodes) (*codex.CodexAuthBundle, error) {
		return bundle, nil
	}
	var state string
	if target {
		state = startRecovery(t, h, fmt.Sprintf(`{"name":%q}`, recoveryName), exchange)
	} else {
		start := recoveryRequest(t, "GET", "codex-auth-url", "", func(c *gin.Context) {
			h.startCodexOAuth(c, nil, "", exchange)
		}, 200)
		state = start["state"].(string)
		t.Cleanup(func() { h.oauth.Complete(state) })
	}
	submitRecovery(t, h, state, "fixture", 200)
	h.lifetime.workers.Wait()
	return recoveryStatus(t, h, state)
}

func TestCodexLoginRejectsUnusableCredentialsBeforeSave(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target bool
		mutate func(*codex.CodexTokenData)
	}{
		{"grant-only", false, func(d *codex.CodexTokenData) { d.AccessToken = "" }},
		{"expired", false, func(d *codex.CodexTokenData) { d.Expire = "2001-01-01T00:00:00Z" }},
		{"invalid-expiry", false, func(d *codex.CodexTokenData) { d.Expire = "invalid" }},
		{"invalid-bearer", true, func(d *codex.CodexTokenData) { d.AccessToken = "fake access" }},
		{"invalid-grant", true, func(d *codex.CodexTokenData) { d.RefreshToken = "fake grant" }},
		{"missing-grant", true, func(d *codex.CodexTokenData) { d.RefreshToken = "" }},
		{"unchanged-grant", true, func(d *codex.CodexTokenData) { d.RefreshToken = "fake-refresh-old" }},
		{"unchanged-access", true, func(d *codex.CodexTokenData) { d.AccessToken = "fake-access-old" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, m, path := recoveryFixture(t, recoveryMetadata())
			before, _ := m.GetByID(recoveryName)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			bundle := recoveryBundle("replacement")
			tc.mutate(&bundle.TokenData)
			status := completeFixtureLogin(t, h, tc.target, bundle)
			if status["status"] != "error" || status["saved"] == true || status["adopted"] == true {
				t.Fatalf("unexpected login result %v", status)
			}
			after, ok := m.GetByID(recoveryName)
			if !ok || len(m.List()) != 1 || before.RuntimeInstanceID() != after.RuntimeInstanceID() {
				t.Fatal("failed login changed runtime credentials")
			}
			saved, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(raw, saved) {
				t.Fatal("failed login changed the existing file")
			}
			files, err := filepath.Glob(filepath.Join(filepath.Dir(path), "*.json"))
			if err != nil || len(files) != 1 {
				t.Fatal("failed login created a file")
			}
		})
	}
}

func TestCodexLoginAcceptsUnexpiredAccessOnly(t *testing.T) {
	h, m, _ := recoveryFixture(t, recoveryMetadata())
	bundle := recoveryBundle("access-only")
	bundle.TokenData.RefreshToken = ""
	bundle.TokenData.IDToken = ""
	if result := completeFixtureLogin(t, h, false, bundle); result["status"] != "ok" || len(m.List()) != 2 {
		t.Fatal(result)
	}
	if err := m.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, a := range m.List() {
		if a.ID == recoveryName {
			continue
		}
		status := a.CodexLifecycleAt(time.Now())
		if a.Metadata["access_token"] != bundle.TokenData.AccessToken || !a.LifecycleSelectable() || a.CodexRefreshGrant() != "" || status.RequiresSignIn || !status.NextRefreshAfter.IsZero() || status.RenewalVerified {
			t.Fatal("access-only credential was altered or queued for refresh")
		}
		return
	}
	t.Fatal("access-only login did not survive reload")
}

func TestCodexLoginResetsScheduleWithoutVerifyingRenewal(t *testing.T) {
	meta := recoveryMetadata()
	meta["refresh_interval_seconds"] = 300
	h, m, path := recoveryFixture(t, meta)
	old, _ := m.GetByID(recoveryName)
	old.LastRefreshedAt = time.Date(2018, 1, 1, 0, 0, 0, 0, time.UTC)
	old.NextRefreshAfter = time.Now().Add(time.Hour * 2)
	if _, err := m.Update(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Second)
	result := completeFixtureLogin(t, h, true, recoveryBundle("current"))
	if result["status"] != "ok" || result["renewal_verified"] != false {
		t.Fatal(result)
	}
	current, _ := m.GetByID(recoveryName)
	saved, err := os.ReadFile(path)
	var fields map[string]any
	if err != nil || json.Unmarshal(saved, &fields) != nil {
		t.Fatal("cannot read login result")
	}
	row := h.credentialView().buildAuthFileEntry(current)
	stamp := current.LastRefreshedAt
	if stamp.Before(start) || stamp.After(time.Now()) || !current.NextRefreshAfter.IsZero() ||
		row["last_refresh"] != stamp || fields["last_refresh"] != stamp.Format(time.RFC3339) || fields["last_refresh"] != current.Metadata["last_refresh"] {
		t.Fatal("previous refresh or retry time survived login")
	}
	if next, ok := row["next_refresh_after"].(time.Time); !ok || !next.Equal(stamp.Add(5*time.Minute)) {
		t.Fatalf("wrong refresh schedule: %v from %v", next, stamp)
	}
}

func TestCodexLoginManualRefreshRequiresNewAccess(t *testing.T) {
	for _, rotate := range []bool{false, true} {
		t.Run(fmt.Sprint(rotate), func(t *testing.T) {
			h, m, path := recoveryFixture(t, recoveryMetadata())
			initial, _ := m.GetByID(recoveryName)
			m.RegisterExecutor(codexPlanRefreshTestExecutor{refreshFn: func(a *coreauth.Auth) (*coreauth.Auth, error) {
				a.Metadata["note"] = "unrelated edit"
				a.Metadata["expired"] = time.Now().Add(time.Hour).Format(time.RFC3339)
				if rotate {
					a.Metadata["refresh_token"] = "fake-refresh-rotated"
				}
				return a, nil
			}})
			r := recoveryRequest(t, "POST", "auth-files/refresh", fmt.Sprintf(`{"name":%q}`, recoveryName), h.RefreshAuthFiles, 200)
			item := r["results"].([]any)[0].(map[string]any)
			if r["ok"] != false || item["ok"] != false || item["code"] != "refresh_failed" {
				t.Fatal("ineffective refresh reported success", r)
			}
			saved, err := os.ReadFile(path)
			var fields map[string]any
			if err != nil || json.Unmarshal(saved, &fields) != nil {
				t.Fatal("cannot read credential")
			}
			current, _ := m.GetByID(recoveryName)
			expected := "fake-refresh-old"
			if rotate {
				expected = "fake-refresh-rotated"
			}
			if current.CodexRefreshGrant() != expected || fields["refresh_token"] != expected || !current.LastRefreshedAt.Equal(initial.LastRefreshedAt) {
				t.Fatal("wrong grant or refresh timestamp")
			}
			for _, key := range []string{"access_token", "expired", "note", "last_refresh", "credential_uid"} {
				if initial.Metadata[key] != current.Metadata[key] || fields[key] != initial.Metadata[key] {
					t.Fatal("ineffective refresh modified", key)
				}
			}
			state := current.CodexLifecycleAt(time.Now())
			if state.RenewalVerified || state.RefreshError == nil || state.RefreshError.Code != "refresh_no_new_access" || state.NextRefreshAfter.IsZero() {
				t.Fatalf("wrong failure evidence: %+v", state)
			}
		})
	}
}

func TestCodexLoginRechecksRecordAfterHook(t *testing.T) {
	for _, mode := range []string{"cleared", "expired", "storage", "path", "note"} {
		t.Run(mode, func(t *testing.T) {
			h, m, _ := recoveryFixture(t, recoveryMetadata())
			h.SetPostAuthHook(func(_ context.Context, a *coreauth.Auth) error {
				switch mode {
				case "cleared":
					a.Metadata["access_token"] = ""
				case "expired":
					a.Metadata["expired"] = "2001-02-03T00:00:00Z"
				case "storage":
					a.Storage.(*codex.CodexTokenStorage).RefreshToken = "other-grant"
				case "path":
					a.ID = "subdir/fixture.json"
					a.FileName = a.ID
				case "note":
					a.Metadata["note"] = "hook"
				}
				return nil
			})
			status := completeFixtureLogin(t, h, false, recoveryBundle("hook"))
			if mode == "note" {
				if status["status"] != "ok" || len(m.List()) != 2 {
					t.Fatal("metadata hook no longer supported")
				}
				return
			}
			if status["status"] != "error" || len(m.List()) != 1 {
				t.Fatal("saved inconsistent hook output")
			}
		})
	}
}
