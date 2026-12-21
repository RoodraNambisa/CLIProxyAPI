package management

import (
	"errors"
	"testing"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCodexRecoveryRetryKeepsInstallationTimeInLists(t *testing.T) {
	meta := recoveryMetadata()
	delete(meta, "proxy_url")
	h, m, _ := recoveryFixture(t, meta)
	calls := 0
	m.RegisterExecutor(codexPlanRefreshTestExecutor{refreshFn: func(a *coreauth.Auth) (*coreauth.Auth, error) {
		calls++
		if calls > 1 {
			return nil, errors.New("fake-sensitive")
		}
		a.Metadata["access_token"] = "fake-access-renewed"
		a.Metadata["refresh_token"] = "fake-refresh-renewed"
		a.Metadata["expired"] = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		return a, nil
	}})
	refresh := func(ok bool, code string) {
		t.Helper()
		reply := recoveryRequest(t, "POST", "auth-files/refresh", `{"name":"fixture-recovery.json"}`, h.RefreshAuthFiles, 200)
		rows := reply["results"].([]any)
		if len(rows) != 1 {
			t.Fatalf("unexpected refresh result count: %d", len(rows))
		}
		item := rows[0].(map[string]any)
		if reply["ok"] != ok || item["ok"] != ok || item["code"] != code {
			t.Fatalf("unexpected manual refresh result: %v", reply)
		}
	}
	checkLists := func(expected time.Time, state string) {
		t.Helper()
		for _, query := range []string{"", "?paged=true"} {
			list := recoveryRequest(t, "GET", "auth-files"+query, "", h.ListAuthFiles, 200)
			row := list["files"].([]any)[0].(map[string]any)
			stamp, present := row["renewal_verified_at"]
			if row["renewal_state"] != state || row["renewal_verified"] != (!expected.IsZero()) || present != (!expected.IsZero()) {
				t.Fatalf("list %q state=%v verified=%v time=%v", query, row["renewal_state"], row["renewal_verified"], stamp)
			}
			if present {
				text, _ := stamp.(string)
				got, err := time.Parse(time.RFC3339Nano, text)
				if err != nil || !got.Equal(expected) || got.Location() != time.UTC {
					t.Fatalf("installation time changed in list %q: %v", query, stamp)
				}
			}
			if state == "retry_scheduled" {
				failure, _ := row["refresh_error"].(map[string]any)
				if failure["code"] != "refresh_failed" || row["next_refresh_after"] == nil || row["requires_sign_in"] != false {
					t.Fatal("retry diagnostics missing")
				}
			} else if row["refresh_error"] != nil {
				t.Fatal("stale failure in list")
			}
		}
	}
	refresh(true, "refreshed")
	renewed, _ := m.GetByID(recoveryName)
	verified := renewed.CodexLifecycleAt(time.Now()).RenewalVerifiedAt
	if verified.IsZero() {
		t.Fatal("successful installation not recorded")
	}
	checkLists(verified, "renewal_verified")
	refresh(false, "refresh_failed")
	retry, _ := m.GetByID(recoveryName)
	if calls != 2 || retry.RuntimeInstallationID() != renewed.RuntimeInstallationID() || retry.RuntimeInstanceID() != renewed.RuntimeInstanceID() ||
		retry.CodexRefreshGrant() != renewed.CodexRefreshGrant() || retry.Metadata["access_token"] != renewed.Metadata["access_token"] {
		t.Fatal("transient failure changed the installation")
	}
	checkLists(verified, "retry_scheduled")
	after := retry.CodexLifecycleAt(retry.NextRefreshAfter.Add(time.Second))
	if !after.RenewalVerified || !after.RenewalVerifiedAt.Equal(verified) || after.RenewalState != "renewal_verified" {
		t.Fatal("lost successful renewal after backoff", after)
	}
	state := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, nil)
	submitRecovery(t, h, state, "relogin", 200)
	h.lifetime.workers.Wait()
	if result := recoveryStatus(t, h, state); result["status"] != "ok" || result["renewal_verified"] != false || result["renewal_verified_at"] != nil {
		t.Fatal("new login inherited an earlier renewal")
	}
	checkLists(time.Time{}, "awaiting_first_renewal")
}
