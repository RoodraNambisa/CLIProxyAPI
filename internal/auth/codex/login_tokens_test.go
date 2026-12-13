package codex

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func loginTestJWT(payload string) string {
	return "e30." + base64.RawURLEncoding.EncodeToString([]byte(payload)) + ".sig"
}

func TestCodexLoginRejectsInvalidExchange(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"only-grant", `{"refresh_token":"fixture-grant","expires_in":500}`},
		{"empty", `{"access_token":"","expires_in":500}`},
		{"space", `{"access_token":"not usable","expires_in":500}`},
		{"control", `{"access_token":"fake\u001ftoken","expires_in":500}`},
		{"misplaced-padding", `{"access_token":"a=b","expires_in":500}`},
		{"invalid-grant", `{"access_token":"ok","refresh_token":"bad grant","expires_in":500}`},
		{"unsupported-type", `{"access_token":"ok","token_type":"MAC","expires_in":500}`},
		{"missing-expiry", `{"access_token":"ok"}`},
		{"zero", `{"access_token":"ok","expires_in":0}`},
		{"negative", `{"access_token":"ok","expires_in":-1}`},
		{"overflow", `{"access_token":"ok","expires_in":9223372036854775807}`},
		{"error-string", `{"access_token":"ok","error":"invalid_grant","expires_in":500}`},
		{"error-object", `{"access_token":"ok","expires_in":500,"error":{"message":"fixture-secret"}}`},
		{"expired-audience", fmt.Sprintf(`{"access_token":%q,"expires_in":500}`, loginTestJWT(`{"exp":1,"aud":"client"}`))},
		{"expired-string", fmt.Sprintf(`{"access_token":%q,"expires_in":500}`, loginTestJWT(`{"exp":"0"}`))},
		{"invalid-exp", fmt.Sprintf(`{"access_token":%q,"expires_in":500}`, loginTestJWT(`{"exp":"not-a-date"}`))},
		{"expired-id", fmt.Sprintf(`{"access_token":"ok","id_token":%q,"expires_in":500}`, loginTestJWT(`{"exp":1}`))},
		{"not-utf8", "{\"access_token\":\"ok\",\"expires_in\":500,\"extra\":\"\xff\"}"},
		{"trailing", `{"access_token":"ok","expires_in":500} {}`},
		{"oversize", `{"access_token":"ok","expires_in":500}` + strings.Repeat(" ", maxRefreshResponseBytes)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := journalTestClient(t.TempDir(), func(*http.Request) (*http.Response, error) {
				return journalResponse(http.StatusOK, tc.body), nil
			})
			bundle, err := client.ExchangeCodeForTokens(t.Context(), "fixture-code", &PKCECodes{CodeVerifier: "fixture-verifier"})
			if err == nil || bundle != nil || strings.Contains(err.Error(), "fixture") {
				t.Fatal("invalid exchange accepted or sensitive error returned")
			}
		})
	}
}

func TestCodexLoginAcceptsAccessOnlyAndCapsJWTLifetime(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	early := now.Add(5 * time.Minute)
	for _, tc := range []struct{ name, token string }{
		{"opaque", "opaque-._~+/=="},
		{"jwt", loginTestJWT(fmt.Sprintf(`{"aud":"client","exp":%d}`, early.Unix()))},
		{"numeric-string", loginTestJWT(fmt.Sprintf(`{"exp":"%d"}`, early.Unix()))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := journalTestClient(t.TempDir(), func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodPost || req.GetBody != nil || req.URL.String() != TokenURL || req.FormValue("grant_type") != "authorization_code" {
					t.Fatal("wrong exchange request")
				}
				return journalResponse(200, fmt.Sprintf(`{"access_token":%q,"token_type":"bearer","expires_in":3600}`, tc.token)), nil
			})
			bundle, err := client.ExchangeCodeForTokensWithRedirect(t.Context(), "fixture-code", "https://example.invalid/callback", &PKCECodes{CodeVerifier: "fixture-verifier"})
			if err != nil || bundle == nil || bundle.TokenData.AccessToken != tc.token || bundle.TokenData.RefreshToken != "" {
				t.Fatal("usable access-only response rejected", err)
			}
			expiry, err := time.Parse(time.RFC3339, bundle.TokenData.Expire)
			if err != nil || !expiry.After(now) || tc.name != "opaque" && !expiry.Equal(early) || tc.name == "opaque" && expiry.Before(now.Add(time.Hour)) {
				t.Fatal("incorrect effective deadline", expiry)
			}
		})
	}
}

func TestCodexLoginExchangeFailureIsLocal(t *testing.T) {
	for _, failure := range []string{"status", "transport", "read", "redirect"} {
		t.Run(failure, func(t *testing.T) {
			calls := 0
			client := journalTestClient(t.TempDir(), func(*http.Request) (*http.Response, error) {
				calls++
				switch failure {
				case "transport":
					return nil, errors.New("fixture-secret")
				case "read":
					r := journalResponse(200, "")
					r.Body = lostRefreshBody{r.Body}
					return r, nil
				case "redirect":
					r := journalResponse(307, "fixture-secret")
					r.Header.Set("Location", "https://example.invalid/fixture-secret")
					return r, nil
				default:
					return journalResponse(400, `{"error_description":"fixture-secret"}`), nil
				}
			})
			bundle, err := client.ExchangeCodeForTokens(t.Context(), "fixture-code", &PKCECodes{CodeVerifier: "fixture-verifier"})
			if err == nil || bundle != nil || calls != 1 || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "fixture") {
				t.Fatal("failed exchange leaked details or retried")
			}
		})
	}
}

func TestCodexLoginAccountScopeSurvivesStringAudience(t *testing.T) {
	var previous string
	for _, account := range []string{"workspace-one", "workspace-two"} {
		id := loginTestJWT(fmt.Sprintf(`{"aud":"fixture-client","email":"same@example.invalid","https://api.openai.com/auth":{"chatgpt_account_id":%q,"chatgpt_plan_type":"plus"}}`, account))
		client := journalTestClient(t.TempDir(), func(*http.Request) (*http.Response, error) {
			return journalResponse(200, fmt.Sprintf(`{"access_token":"opaque","id_token":%q,"expires_in":600}`, id)), nil
		})
		bundle, err := client.ExchangeCodeForTokens(t.Context(), "code", &PKCECodes{CodeVerifier: "verifier"})
		if err != nil || bundle.TokenData.AccountID != account || bundle.TokenData.Email != "same@example.invalid" {
			t.Fatal("identity claims lost", err)
		}
		name, plan := client.CreateTokenStorage(bundle).LoginFileName()
		if plan != "plus" || name == previous || !strings.HasSuffix(name, "-same@example.invalid-plus.json") {
			t.Fatal("login filename lost account scope")
		}
		previous = name
	}
}

func TestCodexLoginRejectsIncompleteRequestLocally(t *testing.T) {
	client := journalTestClient(t.TempDir(), func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid exchange reached transport")
		return nil, errors.New("unexpected call")
	})
	for _, tc := range []struct{ code, verifier string }{
		{" ", "fixture-verifier"}, {"fixture-code", ""},
	} {
		if bundle, err := client.ExchangeCodeForTokens(t.Context(), tc.code, &PKCECodes{CodeVerifier: tc.verifier}); err == nil || bundle != nil {
			t.Fatal("incomplete exchange accepted")
		}
	}
	client.invalidProxy = true
	if bundle, err := client.ExchangeCodeForTokens(t.Context(), "fixture-code", &PKCECodes{CodeVerifier: "fixture-verifier"}); err == nil || bundle != nil {
		t.Fatal("invalid proxy was ignored")
	}
}

func TestCodexRefreshResultRejectsUnusableHTTP200WithoutReplay(t *testing.T) {
	for _, tc := range []struct{ name, access, kind, stage string }{
		{"wrong-type", "fixture-access", "MAC", "response-decode"},
		{"invalid-bearer", "fixture:access", "bearer", "response-decode"},
		{"invalid-exp", loginTestJWT(`{"exp":"never"}`), "Bearer", "response-decode"},
		{"expired", loginTestJWT(`{"exp":1,"aud":"client"}`), "Bearer", "receipt-expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := journalTestClient(t.TempDir(), func(*http.Request) (*http.Response, error) {
				calls++
				return journalResponse(200, fmt.Sprintf(`{"access_token":%q,"refresh_token":"fixture-grant-new","token_type":%q,"expires_in":3600}`, tc.access, tc.kind)), nil
			})
			for range 2 {
				result, err := client.RefreshTokensWithRetry(t.Context(), "fixture-grant-original", 2)
				if result != nil || !RefreshOutcomeUnknown(err) || RefreshFailureStage(err) != tc.stage {
					t.Fatal("malformed response escaped refresh protection", err)
				}
			}
			if calls != 1 {
				t.Fatal("ambiguous exchange replayed")
			}
		})
	}
}
