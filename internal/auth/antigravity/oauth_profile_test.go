package antigravity

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

func unifiedSettings(t *testing.T) {
	t.Helper()
	t.Setenv(envClient, "unified")
	t.Setenv(envUnifiedID, "cpa-test")
	t.Setenv(envUnifiedSecret, "only-for-test")
	t.Setenv(envTrack, "consumer")
}

func TestUnifiedLoginPinsProfileAndVerifier(t *testing.T) {
	unifiedSettings(t)
	var challenge string
	var calls int
	client := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		switch r.URL.String() {
		case TokenEndpoint:
			defer r.Body.Close()
			if err := r.ParseForm(); err != nil {
				t.Fatal(err)
			}
			if r.Form.Get("client_id") != "cpa-test" || r.Form.Get("client_secret") != "only-for-test" || r.Form.Get("code_verifier") == "" || oauth2.S256ChallengeFromVerifier(r.Form.Get("code_verifier")) != challenge || r.Header.Get(accountTrackHeader) != "" {
				t.Error("wrong authorization binding")
			}
			return jsonResponse(`{"access_token":"access","expires_in":3600,"refresh_token":"fixture"}`), nil
		case APIEndpoint + "/v1internal:loadCodeAssist":
			if r.Header.Get(accountTrackHeader) != "consumer" {
				t.Error("missing account track on project discovery")
			}
			return jsonResponse(`{"cloudaicompanionProject":"fixture"}`), nil
		default:
			t.Fatal("unexpected network target")
			return nil, context.Canceled
		}
	})}
	auth, err := NewLogin(nil, client)
	if err != nil {
		t.Fatal(err)
	}
	location, err := url.Parse(auth.BuildAuthURL("state", "http://localhost/oauth-callback"))
	if err != nil {
		t.Fatal(err)
	}
	q := location.Query()
	challenge = q.Get("code_challenge")
	if q.Get("client_id") != "cpa-test" || q.Get("state") != "state" || challenge == "" || q.Get("code_challenge_method") != "S256" || !strings.Contains(q.Get("scope"), codeScope) || q.Has("code_verifier") || q.Has("client_secret") {
		t.Error("invalid login URL")
	}
	t.Setenv(envClient, "consumer")
	t.Setenv(envUnifiedSecret, "changed")
	token, err := auth.ExchangeCodeForTokens(t.Context(), "fixture", "http://localhost/oauth-callback")
	if err != nil {
		t.Fatal(err)
	}
	metadata := map[string]any{}
	token.ApplyProfile(metadata)
	if metadata["client_secret"] != nil || metadata["oauth_client"] != "unified" || metadata["account_track"] != "consumer" || metadata["client_id"] != "cpa-test" || metadata["aicode_scope_granted"] != true {
		t.Error("client selection was not preserved")
	}
	if project, err := auth.FetchProjectID(t.Context(), token.AccessToken); err != nil || project != "fixture" || calls != 2 {
		t.Fatal("project discovery failed", err)
	}
}

func TestUnifiedRefreshReductionAndIsolation(t *testing.T) {
	unifiedSettings(t)
	legacy := map[string]any{"oauth_client": "legacy", "unified": true}
	unified := map[string]any{"oauth_client": "enterprise", "refresh_token": "original"}
	business := map[string]any{"unified": true, "account_track": "business"}
	if RefreshPartition(legacy) == RefreshPartition(unified) || RefreshPartition(unified) == RefreshPartition(business) {
		t.Fatal("concurrent grants can collide")
	}
	var count int
	client := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		count++
		defer r.Body.Close()
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		if r.URL.String() != TokenEndpoint || r.Header.Get(accountTrackHeader) != "" || r.Form.Get("grant_type") != "refresh_token" {
			t.Error("unexpected grant request")
		}
		if count < 5 {
			if r.Form.Get("client_id") != "cpa-test" || r.Form.Get("scope") == "" || strings.Contains(r.Form.Get("scope"), codeScope) != (count == 1) {
				t.Error("scope or client changed unexpectedly", count)
			}
		} else if r.Form.Get("client_id") != ClientID || r.Form.Has("scope") {
			t.Error("legacy grant behavior changed")
		}
		if count == 1 {
			resp := jsonResponse(`{"error":"invalid_scope"}`)
			resp.StatusCode = 400
			return resp, nil
		}
		return jsonResponse(`{"access_token":"renewed","expires_in":1800}`), nil
	})}
	for _, meta := range []map[string]any{unified, unified, business, legacy} {
		token, err := RefreshToken(t.Context(), client, "original", meta)
		if err != nil {
			t.Fatal(err)
		}
		stamp := token.ApplyRefresh(meta)
		if stamp.IsZero() || meta["last_refresh"] == nil {
			t.Error("missing refresh time")
		}
	}
	if count != 5 || unified["aicode_scope_granted"] != false || unified["refresh_token"] != "original" || business["account_track"] != "business" || legacy["oauth_client"] != "legacy" {
		t.Fatal("profile switched, scope was not retained or refresh token lost")
	}
	t.Setenv(envUnifiedID, "changed")
	if _, err := RefreshToken(t.Context(), client, "original", unified); err == nil || count != 5 {
		t.Error("wrong client used after configuration change")
	}
}

func TestUnifiedRefreshStopsOnFault(t *testing.T) {
	unifiedSettings(t)
	for _, code := range []int{200, 307, 400, 429, 503} {
		calls := 0
		client := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			r.Body.Close()
			reply := jsonResponse(`{"error":"invalid_grant","error_description":"sensitive-source","access_token":"unused","expires_in":1200,"scope":"unrelated"}`)
			if calls > 1 {
				t.Fatal("unexpected retry")
			}
			if code == 200 {
				reply = jsonResponse(`{"access_token":"unused","expires_in":1200,"scope":"unrelated"}`)
			}
			reply.StatusCode = code
			reply.Header.Set("Retry-After", "9")
			reply.Header.Set("Location", "https://other.example.invalid/token")
			return reply, nil
		})}
		got, err := RefreshToken(t.Context(), client, "fixture", map[string]any{"oauth_client": "unified"})
		if got != nil || err == nil || calls != 1 || strings.Contains(err.Error(), "sensitive-source") {
			t.Errorf("invalid handling of status %d", code)
		}
		var retry interface{ RetryAfter() *time.Duration }
		if code == 429 && (!errors.As(err, &retry) || retry.RetryAfter() == nil || *retry.RetryAfter() != 9*time.Second) {
			t.Error("lost cooldown")
		}
	}
	t.Setenv(envUnifiedID, "")
	if _, err := NewLogin(nil, nil); err == nil {
		t.Fatal("missing Unified configuration accepted")
	}
}
