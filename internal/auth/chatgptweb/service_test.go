package chatgptweb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

type loginFixture struct {
	t                           *testing.T
	passwordStatus              int
	passwordBody                string
	passwordCalls               int
	passwordPageCalls           int
	passwordPageHandler         http.HandlerFunc
	passwordVerifyHandler       http.HandlerFunc
	requirePasswordSelection    bool
	authorizePath               string
	authorizeCalls              int
	authorizeResponseBody       string
	authorizeExternalCallback   bool
	authorizePayloadCallback    bool
	authorizeBody               string
	authorizeContinueCalls      int
	authorizeContinueCloudflare bool
	sentinelCalls               int
	sentinelCloudflare          bool
	sentinelObserver            bool
	authorizeRedirect           bool
	authorizeRedirectURL        string
	authorizeRedirectStatus     int
	authorizeFollowURL          string
	authorizeFollowMethod       string
	authorizeFollowStatus       int
	passwordPageRedirect        bool
	passwordRedirect            bool
	passwordRedirectURL         string
	passwordRedirectStatus      int
	passwordRedirectMethod      string
	tokenCalls                  int
	tokenCloudflareRemaining    int
	mfaVerifyCalls              int
	mfaIssueCalls               int
	mfaEmailVerifyCalls         int
	mfaStatus                   int
	mfaBody                     string
	mfaContinuationOnly         bool
	mfaRedirectURL              string
	mfaRedirectStatus           int
	mfaEmailOTPRejectFirst      bool
	mfaEmailOTPRejectAll        bool
	wantTOTP                    string
	wantMFAEmailOTP             string
	emailOTPCalls               int
	emailOTPSendCalls           int
	emailOTPSendStatus          int
	emailOTPSendBody            string
	emailOTPPageCalls           int
	emailOTPPageStatus          int
	emailOTPPageBody            string
	emailOTPResendCalls         int
	emailOTPRejectFirst         bool
	emailOTPRejectAll           bool
	emailOTPStatus              int
	emailOTPBody                string
	wantEmailOTP                string
	state                       string
	codeChallenge               string
	server                      *httptest.Server
	mu                          sync.Mutex
}

func newLoginFixture(t *testing.T, passwordStatus int, passwordBody string) *loginFixture {
	t.Helper()
	fixture := &loginFixture{t: t, passwordStatus: passwordStatus, passwordBody: passwordBody, authorizePath: "/log-in"}
	fixture.server = httptest.NewServer(http.HandlerFunc(fixture.serveHTTP))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func (fixture *loginFixture) serveHTTP(response http.ResponseWriter, request *http.Request) {
	if values := request.Header.Values("DNT"); len(values) != 1 || values[0] != "1" {
		fixture.t.Errorf("login %s DNT = %q, want exactly one default value", request.URL.Path, values)
	}
	if request.Method == http.MethodGet {
		switch request.URL.Path {
		case "/password-page", "/password-redirect", "/authorize-follow", "/authorize-follow-final", "/log-in-or-create-account", "/log-in/password":
			if values := request.Header.Values("Accept"); len(values) != 1 || !strings.HasPrefix(values[0], "text/html") {
				fixture.t.Errorf("navigation %s Accept=%q", request.URL.Path, values)
			}
			if request.Header.Get("Sec-Fetch-Dest") != "document" || request.Header.Get("Sec-Fetch-Mode") != "navigate" {
				fixture.t.Errorf("navigation %s has no document headers", request.URL.Path)
			}
			for _, key := range []string{"Authorization", "Origin", "Content-Type", "Oai-Device-Id", "OpenAI-Sentinel-Token"} {
				if request.Header.Get(key) != "" {
					fixture.t.Errorf("navigation %s leaked %s", request.URL.Path, key)
				}
			}
		}
	}
	switch request.URL.Path {
	case "/api/accounts/authorize":
		fixture.handleAuthorize(response, request)
	case "/backend-api/sentinel/req":
		fixture.handleSentinel(response, request)
	case "/api/accounts/authorize/continue":
		fixture.handleAuthorizeContinue(response, request)
	case "/log-in", "/log-in/password":
		if request.URL.Path == "/log-in/password" {
			fixture.mu.Lock()
			fixture.passwordPageCalls++
			fixture.mu.Unlock()
			if fixture.passwordPageHandler != nil {
				fixture.passwordPageHandler(response, request)
				return
			}
		}
		response.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(response, "login")
	case "/log-in-or-create-account":
		response.Header().Set("Content-Type", "text/html; charset=utf-8")
		response.Header().Set("Server", "cloudflare")
		_, _ = io.WriteString(response, `<html><title>Log in or sign up - OpenAI</title><form><input name="username" type="email"></form><script>window.__CF$cv$params={};</script><script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script></html>`)
	case "/api/accounts/email-otp/send":
		fixture.handleEmailOTPSend(response, request)
	case "/email-verification":
		fixture.handleEmailOTPPage(response, request)
	case "/password-page":
		if fixture.passwordPageRedirect {
			http.Redirect(response, request, fixture.callbackURL(), http.StatusFound)
			return
		}
		response.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(response, "password")
	case "/authorize-follow", "/authorize-follow-final":
		if fixture.authorizeFollowMethod != "" && request.Method != fixture.authorizeFollowMethod {
			fixture.t.Errorf("authorize follow method = %s, want %s", request.Method, fixture.authorizeFollowMethod)
		}
		if request.Method == http.MethodPost {
			if request.Header.Get("OpenAI-Sentinel-Token") == "" {
				fixture.t.Error("same-origin authorize replay omitted sentinel token")
			}
			var body struct {
				Username struct {
					Value string `json:"value"`
					Kind  string `json:"kind"`
				} `json:"username"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				fixture.t.Errorf("decode replayed authorize request: %v", err)
			} else if body.Username.Value != "person@example.com" || body.Username.Kind != "email" {
				fixture.t.Errorf("replayed authorize username = %#v", body.Username)
			}
		}
		targetURL := fixture.authorizeFollowURL
		status := fixture.authorizeFollowStatus
		if request.URL.Path == "/authorize-follow-final" || targetURL == "" {
			targetURL = fixture.callbackURL()
			status = http.StatusFound
		}
		if status == 0 {
			status = http.StatusFound
		}
		http.Redirect(response, request, targetURL, status)
	case "/password-redirect":
		fixture.handlePasswordRedirect(response, request)
	case "/auth/callback":
		_, _ = io.WriteString(response, "callback")
	case "/api/accounts/password/verify":
		fixture.handlePassword(response, request)
	case "/api/accounts/email-otp/validate":
		fixture.handleEmailOTP(response, request)
	case "/api/accounts/email-otp/resend":
		fixture.handleEmailOTPResend(response, request)
	case "/api/accounts/mfa/issue_challenge":
		fixture.handleMFAIssue(response, request)
	case "/api/accounts/mfa/verify", "/mfa-verify-follow":
		fixture.handleMFAVerify(response, request)
	case "/api/accounts/oauth/token":
		fixture.handleTokenExchange(response, request)
	default:
		if strings.HasPrefix(request.URL.Path, "/mfa-challenge/") {
			if request.Method == http.MethodPost {
				fixture.handleMFAVerify(response, request)
				return
			}
			response.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(response, "<html><body>MFA challenge</body></html>")
			return
		}
		fixture.t.Errorf("unexpected request: %s %s", request.Method, request.URL.String())
		http.NotFound(response, request)
	}
}

func (fixture *loginFixture) handlePasswordRedirect(response http.ResponseWriter, request *http.Request) {
	if request.Method != fixture.passwordRedirectMethod {
		fixture.t.Errorf("password redirect method = %s, want %s", request.Method, fixture.passwordRedirectMethod)
	}
	if request.Method == http.MethodPost {
		if request.Header.Get("OpenAI-Sentinel-Token") == "" {
			fixture.t.Error("same-origin password replay omitted sentinel token")
		}
		var body map[string]string
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			fixture.t.Errorf("decode replayed password: %v", err)
		} else if body["password"] != "correct-password" {
			fixture.t.Error("same-origin password replay changed password")
		}
	} else if request.Header.Get("OpenAI-Sentinel-Token") != "" {
		fixture.t.Error("GET password redirect leaked sentinel token")
	}
	http.Redirect(response, request, fixture.callbackURL(), http.StatusFound)
}

func (fixture *loginFixture) handleAuthorize(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		fixture.t.Errorf("authorize method = %s", request.Method)
	}
	fixture.mu.Lock()
	fixture.authorizeCalls++
	fixture.mu.Unlock()
	query := request.URL.Query()
	for key, want := range map[string]string{
		"client_id":             OAuthClientID,
		"audience":              AudienceURL,
		"response_type":         "code",
		"response_mode":         "query",
		"code_challenge_method": "S256",
	} {
		if got := query.Get(key); got != want {
			fixture.t.Errorf("authorize %s = %q, want %q", key, got, want)
		}
	}
	if query.Get("nonce") == "" || query.Get("device_id") == "" || query.Get("login_hint") != "person@example.com" {
		fixture.t.Errorf("authorize query = %s", request.URL.RawQuery)
	}
	fixture.mu.Lock()
	fixture.state = query.Get("state")
	fixture.codeChallenge = query.Get("code_challenge")
	fixture.mu.Unlock()
	http.SetCookie(response, &http.Cookie{Name: "login_session", Value: "session", Path: "/", HttpOnly: true})
	if fixture.authorizeExternalCallback {
		response.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(response, `{"continue_url":%q,"page":{"type":"external_url"}}`, fixture.callbackURL())
		return
	}
	if fixture.authorizePayloadCallback {
		response.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(response, `{"page":{"type":"external_url","payload":{"url":%q}}}`, fixture.callbackURL())
		return
	}
	if fixture.authorizeResponseBody != "" {
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, fixture.authorizeResponseBody)
		return
	}
	http.Redirect(response, request, fixture.authorizePath, http.StatusFound)
}

func (fixture *loginFixture) handleSentinel(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		fixture.t.Errorf("sentinel method = %s", request.Method)
	}
	fixture.mu.Lock()
	fixture.sentinelCalls++
	cloudflare := fixture.sentinelCloudflare
	fixture.mu.Unlock()
	if cloudflare {
		response.Header().Set("CF-Ray", "challenge-ray")
		response.Header().Set("Content-Type", "text/html")
		response.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(response, `<html><script src="/cdn-cgi/challenge-platform/h/g/orchestrate/chl_page/v1"></script></html>`)
		return
	}
	var body map[string]any
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		fixture.t.Errorf("decode sentinel request: %v", err)
	}
	if body["flow"] != "authorize_continue" && body["flow"] != "password_verify" && body["flow"] != "email_otp_validate" {
		fixture.t.Errorf("sentinel flow = %#v", body["flow"])
	}
	response.Header().Set("Content-Type", "application/json")
	if fixture.sentinelObserver && body["flow"] == "email_otp_validate" {
		_, _ = io.WriteString(response, `{"token":"fixture-challenge","proofofwork":{"required":false},"so":{"required":true,"collector_dx":"collector","snapshot_dx":"snapshot"}}`)
		return
	}
	_, _ = io.WriteString(response, `{"token":"fixture-challenge","proofofwork":{"required":false}}`)
}

func (fixture *loginFixture) handleEmailOTP(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		fixture.t.Errorf("email OTP method = %s", request.Method)
	}
	if request.Header.Get("OpenAI-Sentinel-Token") == "" || request.Header.Get("Oai-Device-Id") == "" {
		fixture.t.Errorf("email OTP headers missing: %#v", request.Header)
	}
	if fixture.sentinelObserver && request.Header.Get("OpenAI-Sentinel-So-Token") == "" {
		fixture.t.Errorf("email OTP Session Observer header missing: %#v", request.Header)
	}
	var body map[string]string
	if errDecode := json.NewDecoder(request.Body).Decode(&body); errDecode != nil {
		fixture.t.Errorf("decode email OTP request: %v", errDecode)
	}
	fixture.mu.Lock()
	fixture.emailOTPCalls++
	call := fixture.emailOTPCalls
	wantCode := fixture.wantEmailOTP
	status := fixture.emailOTPStatus
	responseBody := fixture.emailOTPBody
	rejectFirst := fixture.emailOTPRejectFirst
	rejectAll := fixture.emailOTPRejectAll
	fixture.mu.Unlock()
	if body["code"] != wantCode {
		fixture.t.Errorf("email OTP code = %q, want %q", body["code"], wantCode)
	}
	response.Header().Set("Content-Type", "application/json")
	if rejectAll || (rejectFirst && call == 1) {
		response.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(response, `{"error":{"code":"wrong_email_otp_code","message":"wrong code"}}`)
		return
	}
	if status != 0 {
		response.WriteHeader(status)
	}
	if responseBody != "" {
		_, _ = io.WriteString(response, responseBody)
		return
	}
	_, _ = fmt.Fprintf(response, `{"continue_url":%q,"page":{"type":"authorized"}}`, fixture.callbackURL())
}

func (fixture *loginFixture) handleEmailOTPSend(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		fixture.t.Errorf("email OTP send method = %s", request.Method)
	}
	if request.Header.Get("Sec-Fetch-Dest") != "document" || request.Header.Get("Sec-Fetch-Mode") != "navigate" || request.Header.Get("Referer") == "" {
		fixture.t.Errorf("email OTP send headers = %#v", request.Header)
	}
	fixture.mu.Lock()
	fixture.emailOTPSendCalls++
	status := fixture.emailOTPSendStatus
	body := fixture.emailOTPSendBody
	fixture.mu.Unlock()
	response.Header().Set("Content-Type", "text/html")
	if status != 0 {
		response.WriteHeader(status)
	}
	if body == "" {
		body = "sent"
	}
	_, _ = io.WriteString(response, body)
}

func (fixture *loginFixture) handleEmailOTPPage(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		fixture.t.Errorf("email OTP page method = %s", request.Method)
	}
	fixture.mu.Lock()
	requireNavigationHeaders := fixture.emailOTPSendCalls > 0
	fixture.emailOTPPageCalls++
	status := fixture.emailOTPPageStatus
	body := fixture.emailOTPPageBody
	fixture.mu.Unlock()
	if requireNavigationHeaders && (request.Header.Get("Sec-Fetch-Dest") != "document" || request.Header.Get("Sec-Fetch-Mode") != "navigate") {
		fixture.t.Errorf("email OTP page headers = %#v", request.Header)
	}
	response.Header().Set("Content-Type", "text/html")
	if status != 0 {
		response.WriteHeader(status)
	}
	if body == "" {
		body = "email verification"
	}
	_, _ = io.WriteString(response, body)
}

func (fixture *loginFixture) handleEmailOTPResend(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		fixture.t.Errorf("email OTP resend method = %s", request.Method)
	}
	if request.Header.Get("Oai-Device-Id") == "" || request.Header.Get("Origin") != fixture.server.URL {
		fixture.t.Errorf("email OTP resend headers = %#v", request.Header)
	}
	fixture.mu.Lock()
	fixture.emailOTPResendCalls++
	fixture.mu.Unlock()
	response.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(response, `{}`)
}

func (fixture *loginFixture) handleMFAIssue(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		fixture.t.Errorf("MFA issue method = %s", request.Method)
	}
	if request.Header.Get("Oai-Device-Id") == "" || request.Header.Get("Origin") != fixture.server.URL {
		fixture.t.Errorf("MFA issue headers = %#v", request.Header)
	}
	var body map[string]any
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		fixture.t.Errorf("decode MFA issue request: %v", err)
	}
	if body["id"] != "email-factor" || body["type"] != "email" || body["mfa_request_id"] != "mfa-request" {
		fixture.t.Errorf("MFA issue body = %#v", body)
	}
	fixture.mu.Lock()
	fixture.mfaIssueCalls++
	call := fixture.mfaIssueCalls
	fixture.mu.Unlock()
	wantForceFresh := call > 1
	if gotForceFresh, ok := body["force_fresh_challenge"].(bool); !ok || gotForceFresh != wantForceFresh {
		fixture.t.Errorf("MFA issue force_fresh_challenge = %#v, want %t", body["force_fresh_challenge"], wantForceFresh)
	}
	response.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(response, `{}`)
}

func (fixture *loginFixture) handleAuthorizeContinue(response http.ResponseWriter, request *http.Request) {
	fixture.mu.Lock()
	fixture.authorizeContinueCalls++
	cloudflare := fixture.authorizeContinueCloudflare
	fixture.mu.Unlock()
	if cloudflare {
		response.Header().Set("CF-Ray", "challenge-ray")
		response.Header().Set("Content-Type", "text/html")
		response.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(response, `<html><title>Just a moment...</title></html>`)
		return
	}
	if request.Header.Get("OpenAI-Sentinel-Token") == "" || request.Header.Get("Oai-Device-Id") == "" {
		fixture.t.Errorf("authorize/continue headers missing: %#v", request.Header)
	}
	var body struct {
		Username struct {
			Value string `json:"value"`
			Kind  string `json:"kind"`
		} `json:"username"`
	}
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		fixture.t.Errorf("decode authorize/continue: %v", err)
	}
	if body.Username.Value != "person@example.com" || body.Username.Kind != "email" {
		fixture.t.Errorf("authorize/continue username = %#v", body.Username)
	}
	if fixture.authorizeRedirectURL != "" {
		status := fixture.authorizeRedirectStatus
		if status == 0 {
			status = http.StatusFound
		}
		response.Header().Set("Location", fixture.authorizeRedirectURL)
		response.WriteHeader(status)
		return
	}
	if fixture.authorizeRedirect {
		http.Redirect(response, request, fixture.callbackURL(), http.StatusFound)
		return
	}
	response.Header().Set("Content-Type", "application/json")
	if fixture.authorizeBody != "" {
		_, _ = io.WriteString(response, fixture.authorizeBody)
		return
	}
	_, _ = io.WriteString(response, `{"continue_url":"/password-page","page":{"type":"password"}}`)
}

func (fixture *loginFixture) handlePassword(response http.ResponseWriter, request *http.Request) {
	if fixture.passwordVerifyHandler != nil {
		fixture.passwordVerifyHandler(response, request)
		return
	}
	if values := request.Header.Values("Accept"); len(values) != 1 || values[0] != "application/json" || request.Header.Get("Sec-Fetch-Mode") != "cors" {
		fixture.t.Errorf("password API inherited navigation headers: accept=%q", values)
	}
	fixture.mu.Lock()
	fixture.passwordCalls++
	passwordPageCalls := fixture.passwordPageCalls
	fixture.mu.Unlock()
	if fixture.requirePasswordSelection {
		cookie, errCookie := request.Cookie("password-selected")
		if passwordPageCalls != 1 || errCookie != nil || cookie.Value != "selected" {
			fixture.t.Error("password verification did not reuse the selected password session")
		}
	}
	if request.Header.Get("OpenAI-Sentinel-Token") == "" {
		fixture.t.Error("password request did not include a sentinel token")
	}
	var body map[string]string
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		fixture.t.Errorf("decode password request: %v", err)
	}
	if body["password"] != "correct-password" {
		fixture.t.Errorf("password request value did not match fixture input")
	}
	if fixture.passwordRedirect {
		http.Redirect(response, request, fixture.callbackURL(), http.StatusFound)
		return
	}
	if fixture.passwordRedirectURL != "" {
		response.Header().Set("Location", fixture.passwordRedirectURL)
		response.WriteHeader(fixture.passwordRedirectStatus)
		return
	}
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(fixture.passwordStatus)
	if fixture.passwordBody != "" {
		_, _ = io.WriteString(response, fixture.passwordBody)
		return
	}
	_, _ = fmt.Fprintf(response, `{"continue_url":%q,"page":{"type":"authorized"}}`, fixture.callbackURL())
}

func (fixture *loginFixture) handleMFAVerify(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		fixture.t.Errorf("MFA verify method = %s", request.Method)
	}
	if request.Header.Get("Oai-Device-Id") == "" || request.Header.Get("Origin") != fixture.server.URL {
		fixture.t.Errorf("MFA verify headers = %#v", request.Header)
	}
	var body map[string]string
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		fixture.t.Errorf("decode MFA verify request: %v", err)
	}
	fixture.mu.Lock()
	fixture.mfaVerifyCalls++
	wantTOTP := fixture.wantTOTP
	wantEmailOTP := fixture.wantMFAEmailOTP
	fixture.mu.Unlock()
	if body["type"] == "email" {
		fixture.mu.Lock()
		fixture.mfaEmailVerifyCalls++
		emailCall := fixture.mfaEmailVerifyCalls
		rejectFirst := fixture.mfaEmailOTPRejectFirst
		rejectAll := fixture.mfaEmailOTPRejectAll
		fixture.mu.Unlock()
		if body["id"] != "email-factor" || body["mfa_request_id"] != "mfa-request" || body["code"] != wantEmailOTP {
			fixture.t.Errorf("MFA email verify body = %#v", body)
		}
		if rejectAll || (rejectFirst && emailCall == 1) {
			response.Header().Set("Content-Type", "application/json")
			response.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(response, `{"error":{"code":"wrong_email_otp_code","message":"wrong code"}}`)
			return
		}
	} else if body["id"] != "totp-factor" || body["type"] != "totp" || body["mfa_request_id"] != "mfa-request" || body["code"] != wantTOTP {
		fixture.t.Errorf("MFA TOTP verify body = %#v", body)
	}
	if request.URL.Path == "/api/accounts/mfa/verify" && fixture.mfaRedirectURL != "" {
		response.Header().Set("Location", fixture.mfaRedirectURL)
		response.WriteHeader(fixture.mfaRedirectStatus)
		return
	}
	response.Header().Set("Content-Type", "application/json")
	if fixture.mfaStatus != 0 {
		response.WriteHeader(fixture.mfaStatus)
	}
	if fixture.mfaBody != "" {
		_, _ = io.WriteString(response, fixture.mfaBody)
		return
	}
	if fixture.mfaContinuationOnly {
		_, _ = fmt.Fprintf(response, `{"continue_url":%q}`, fixture.callbackURL())
		return
	}
	_, _ = fmt.Fprintf(response, `{"continue_url":%q,"page":{"type":"authorized"}}`, fixture.callbackURL())
}

func (fixture *loginFixture) callbackURL() string {
	fixture.mu.Lock()
	state := fixture.state
	fixture.mu.Unlock()
	return fixture.server.URL + "/auth/callback?code=fixture-code&state=" + url.QueryEscape(state)
}

func (fixture *loginFixture) handleTokenExchange(response http.ResponseWriter, request *http.Request) {
	fixture.mu.Lock()
	fixture.tokenCalls++
	cloudflare := fixture.tokenCloudflareRemaining > 0
	if cloudflare {
		fixture.tokenCloudflareRemaining--
	}
	wantChallenge := fixture.codeChallenge
	fixture.mu.Unlock()
	if cloudflare {
		response.Header().Set("CF-Ray", "challenge-ray")
		response.Header().Set("Content-Type", "text/html")
		response.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(response, `<html><script src="/cdn-cgi/challenge-platform/h/g/orchestrate/chl_page/v1"></script></html>`)
		return
	}
	var body struct {
		ClientID     string `json:"client_id"`
		CodeVerifier string `json:"code_verifier"`
		GrantType    string `json:"grant_type"`
		Code         string `json:"code"`
		RedirectURI  string `json:"redirect_uri"`
	}
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		fixture.t.Errorf("decode token exchange: %v", err)
	}
	digest := sha256.Sum256([]byte(body.CodeVerifier))
	if got := base64.RawURLEncoding.EncodeToString(digest[:]); got != wantChallenge {
		fixture.t.Errorf("code verifier challenge = %q, want %q", got, wantChallenge)
	}
	if body.ClientID != OAuthClientID || body.GrantType != "authorization_code" || body.Code != "fixture-code" {
		fixture.t.Errorf("token exchange body = %#v", body)
	}
	expiresAt := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.UTC).Unix()
	response.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(response, `{"access_token":%q,"refresh_token":"refresh-token","id_token":"id-token"}`, testJWT(expiresAt))
}

func (fixture *loginFixture) options(now time.Time) Options {
	return Options{
		AuthBaseURL:     fixture.server.URL,
		SentinelBaseURL: fixture.server.URL,
		RedirectURL:     fixture.server.URL + "/auth/callback",
		Rand:            zeroReader{},
		Now:             func() time.Time { return now },
	}
}

func TestServiceLogin(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	fixture := newLoginFixture(t, http.StatusOK, "")
	service := newTestWebService(fixture.options(fixedNow))
	credential, err := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: "JBSWY3DPEHPK3PXP",
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.Type != Provider || credential.LifecycleState != LifecycleActive {
		t.Fatalf("credential lifecycle = %q/%q", credential.Type, credential.LifecycleState)
	}
	if credential.RefreshToken != "refresh-token" || credential.TOTPSecret != "JBSWY3DPEHPK3PXP" {
		t.Fatal("credential tokens or retained TOTP secret did not match")
	}
	if credential.Expired != "2026-07-17T12:00:00Z" || credential.LastLoginAt != "2026-07-16T12:00:00Z" {
		t.Fatalf("credential scheduling timestamps = expired %q, login %q", credential.Expired, credential.LastLoginAt)
	}
	fixture.mu.Lock()
	tokenCalls := fixture.tokenCalls
	fixture.mu.Unlock()
	if tokenCalls != 1 {
		t.Fatalf("token exchange calls = %d, want 1", tokenCalls)
	}
	if len(credential.Cookies) == 0 || credential.Persona.Profile != "chrome_146" ||
		chromeMajor(credential.Persona.UserAgent) != "146" {
		t.Fatal("login did not persist cookies and persona")
	}
}

func TestServiceLoginAcceptsCurrentCombinedLoginPage(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizePath = "/log-in-or-create-account"
	service := newTestWebService(fixture.options(time.Now()))
	credential, err := service.Login(t.Context(), LoginInput{
		Email: "person@example.com", Password: "correct-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture.mu.Lock()
	tokenCalls, passwordCalls := fixture.tokenCalls, fixture.passwordCalls
	fixture.mu.Unlock()
	if credential.LifecycleState != LifecycleActive || tokenCalls != 1 || passwordCalls != 1 {
		t.Fatalf("login did not finish exactly once: state=%s token=%d password=%d", credential.LifecycleState, tokenCalls, passwordCalls)
	}
}

func TestServiceLoginConsumesAuthorizeJSONCallback(t *testing.T) {
	for _, test := range []struct {
		name      string
		configure func(*loginFixture)
	}{
		{name: "top-level continue URL", configure: func(fixture *loginFixture) { fixture.authorizeExternalCallback = true }},
		{name: "external payload URL", configure: func(fixture *loginFixture) { fixture.authorizePayloadCallback = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
			fixture := newLoginFixture(t, http.StatusOK, "")
			test.configure(fixture)
			service := newTestWebService(fixture.options(fixedNow))
			credential, err := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if err != nil {
				t.Fatalf("Login() error = %v", err)
			}
			if credential.LifecycleState != LifecycleActive || credential.AccessToken == "" {
				t.Fatalf("credential = %#v", credential)
			}
			fixture.mu.Lock()
			authorizeContinueCalls := fixture.authorizeContinueCalls
			passwordCalls := fixture.passwordCalls
			tokenCalls := fixture.tokenCalls
			fixture.mu.Unlock()
			if authorizeContinueCalls != 0 || passwordCalls != 0 || tokenCalls != 1 {
				t.Fatalf("calls = authorize_continue:%d password:%d token:%d", authorizeContinueCalls, passwordCalls, tokenCalls)
			}
		})
	}
}

func TestServicePasswordTOTPSelectsPasswordFromInitialEmailVerificationEnvelope(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeResponseBody = `{"continue_url":"/email-verification","page":{"type":"passwordless_login"}}`
	service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
	credential, errLogin := service.Login(t.Context(), LoginInput{Credential: &Credential{
		Email:       "person@example.com",
		Password:    "correct-password",
		LoginMethod: LoginMethodPasswordTOTP,
	}})
	if errLogin != nil {
		t.Fatal(errLogin)
	}
	if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
		t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
	}
	fixture.mu.Lock()
	passwordPageCalls := fixture.passwordPageCalls
	passwordCalls := fixture.passwordCalls
	fixture.mu.Unlock()
	if passwordPageCalls != 1 || passwordCalls != 1 {
		t.Fatalf("password page/verify calls = %d/%d, want 1/1", passwordPageCalls, passwordCalls)
	}
}

func TestServiceLoginReportsAuthorizationCompletionStage(t *testing.T) {
	tests := []struct {
		name          string
		configure     func(*loginFixture)
		expectedStage string
	}{
		{
			name: "authorize",
			configure: func(fixture *loginFixture) {
				fixture.authorizeResponseBody = `{}`
			},
			expectedStage: "authorize",
		},
		{
			name: "password verify",
			configure: func(fixture *loginFixture) {
				fixture.passwordBody = `{}`
			},
			expectedStage: "password_verify",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			test.configure(fixture)
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, errLogin := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			authError, ok := AsAuthError(errLogin)
			if !ok || authError.Code != "authorization_completion_required" ||
				authError.FailureStage != test.expectedStage || authError.Attempts != 1 {
				t.Fatalf("Login() error = %#v", errLogin)
			}
			if credential == nil || credential.LifecycleState != LifecycleInteractionRequired {
				t.Fatalf("credential = %#v", credential)
			}
		})
	}
}

func TestServiceLoginStartsFreshFlowAfterOneTimeCloudflareChallenge(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.tokenCloudflareRemaining = 1
	proxy := newLoginConnectProxy(t, nil)
	template := strings.Replace(proxy.URL, "http://", "http://session-{1}:secret@", 1)

	service := newTestWebService(fixture.options(fixedNow))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:    "person@example.com",
		Password: "correct-password",
		LoginProxy: LoginProxyConfig{
			Enabled:            true,
			URLTemplate:        template,
			PlaceholderCharset: "ab",
			RotateOnRetry:      true,
			RequestAttempts:    3,
			FlowAttempts:       2,
			AcquisitionTimeout: 5 * time.Second,
		},
	})
	if errLogin != nil {
		t.Fatalf("Login() error = %v", errLogin)
	}
	if credential == nil || credential.LifecycleState != LifecycleActive {
		t.Fatalf("credential = %#v", credential)
	}
	fixture.mu.Lock()
	gotTokenCalls := fixture.tokenCalls
	authorizeContinueCalls := fixture.authorizeContinueCalls
	fixture.mu.Unlock()
	if gotTokenCalls != 2 || authorizeContinueCalls != 2 {
		t.Fatalf("token proxy calls = %d, authorize flows = %d; want 2 and 2", gotTokenCalls, authorizeContinueCalls)
	}
}

func TestServiceLoginReportsCloudflareAfterRequestAndFlowRetries(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeContinueCloudflare = true
	proxy := newLoginConnectProxy(t, nil)
	template := strings.Replace(proxy.URL, "http://", "http://session-{1}:secret@", 1)

	service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:    "person@example.com",
		Password: "correct-password",
		LoginProxy: LoginProxyConfig{
			Enabled:            true,
			URLTemplate:        template,
			PlaceholderCharset: "ab",
			RotateOnRetry:      true,
			RequestAttempts:    2,
			FlowAttempts:       2,
			AcquisitionTimeout: 5 * time.Second,
		},
	})
	authError, ok := AsAuthError(errLogin)
	if !ok || authError.Code != "cloudflare_challenge" || authError.FailureStage != "authorize_continue" || authError.Attempts != 2 {
		t.Fatalf("Login() error = %#v", errLogin)
	}
	if credential == nil || credential.LifecycleState == LifecycleDead {
		t.Fatalf("Cloudflare challenge marked credential dead: %#v", credential)
	}
	fixture.mu.Lock()
	gotAuthorizeCalls := fixture.authorizeContinueCalls
	fixture.mu.Unlock()
	if gotAuthorizeCalls != 4 {
		t.Fatalf("authorize calls = %d, want 4", gotAuthorizeCalls)
	}
}

func TestServiceLoginReportsCloudflareWithoutLoginProxy(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeContinueCloudflare = true

	service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:    "person@example.com",
		Password: "correct-password",
	})
	authError, ok := AsAuthError(errLogin)
	if !ok || authError.Code != "cloudflare_challenge" ||
		authError.FailureStage != "authorize_continue" || authError.Attempts != 1 {
		t.Fatalf("Login() error = %#v", errLogin)
	}
	if credential == nil || credential.LifecycleState == LifecycleDead {
		t.Fatalf("Cloudflare challenge marked credential dead: %#v", credential)
	}
	fixture.mu.Lock()
	gotAuthorizeCalls := fixture.authorizeContinueCalls
	fixture.mu.Unlock()
	if gotAuthorizeCalls != 1 {
		t.Fatalf("authorize calls = %d, want 1", gotAuthorizeCalls)
	}
}

func TestServiceLoginReportsCloudflareFromSentinelStage(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.sentinelCloudflare = true
	proxy := newLoginConnectProxy(t, nil)
	template := strings.Replace(proxy.URL, "http://", "http://session-{1}:secret@", 1)

	service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:    "person@example.com",
		Password: "correct-password",
		LoginProxy: LoginProxyConfig{
			Enabled:            true,
			URLTemplate:        template,
			PlaceholderCharset: "ab",
			RotateOnRetry:      true,
			RequestAttempts:    2,
			FlowAttempts:       2,
			AcquisitionTimeout: 5 * time.Second,
		},
	})
	authError, ok := AsAuthError(errLogin)
	if !ok || authError.Code != "cloudflare_challenge" || authError.FailureStage != "sentinel" || authError.Attempts != 2 {
		t.Fatalf("Login() error = %#v", errLogin)
	}
	if credential == nil || credential.LifecycleState == LifecycleDead {
		t.Fatalf("Cloudflare challenge marked credential dead: %#v", credential)
	}
	fixture.mu.Lock()
	gotSentinelCalls := fixture.sentinelCalls
	fixture.mu.Unlock()
	if gotSentinelCalls != 4 {
		t.Fatalf("sentinel calls = %d, want 4", gotSentinelCalls)
	}
}

func TestServiceReloginRestoresCookieBrowserIdentity(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	fixture := newLoginFixture(t, http.StatusOK, "")
	service := newTestWebService(fixture.options(fixedNow))
	authURL, err := url.Parse(fixture.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	credential, err := service.Login(t.Context(), LoginInput{
		Credential: &Credential{
			Email:    "person@example.com",
			Password: "correct-password",
			Cookies: []Cookie{{
				Name: "oai-did", Value: "existing-device", Host: authURL.Hostname(), Path: "/",
			}},
		},
		Relogin: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.DeviceID != "existing-device" {
		t.Fatalf("device ID = %q, want existing-device", credential.DeviceID)
	}
	if strings.TrimSpace(credential.SessionID) == "" {
		t.Fatal("re-login did not initialize a stable session ID")
	}
}

func TestServiceLoginCapturesFollowedOAuthCallbacks(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*loginFixture)
	}{
		{
			name: "authorize continue",
			configure: func(fixture *loginFixture) {
				fixture.authorizeRedirect = true
			},
		},
		{
			name: "authorize continuation page",
			configure: func(fixture *loginFixture) {
				fixture.passwordPageRedirect = true
			},
		},
		{
			name: "password verify",
			configure: func(fixture *loginFixture) {
				fixture.passwordRedirect = true
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			test.configure(fixture)
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, err := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if err != nil {
				t.Fatal(err)
			}
			if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
				t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
			}
		})
	}
}

func TestServiceLoginDoesNotReplayPasswordAcrossOrigins(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			redirected := make(chan struct {
				body          string
				sentinelToken string
			}, 1)
			target := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				payload, _ := io.ReadAll(request.Body)
				redirected <- struct {
					body          string
					sentinelToken string
				}{body: string(payload), sentinelToken: request.Header.Get("OpenAI-Sentinel-Token")}
				response.WriteHeader(http.StatusNoContent)
			}))
			defer target.Close()

			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.passwordRedirectURL = target.URL + "/capture"
			fixture.passwordRedirectStatus = status
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			_, err := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if err == nil {
				t.Fatal("Login() succeeded after an untrusted password redirect")
			}
			authError, ok := AsAuthError(err)
			if !ok || authError.Code != "oauth_redirect_untrusted" || authError.LifecycleState != LifecycleInteractionRequired {
				t.Fatalf("Login() error = %#v, want oauth_redirect_untrusted interaction_required", err)
			}

			select {
			case request := <-redirected:
				t.Fatalf("cross-origin target received password request: body %q, sentinel token %q", request.body, request.sentinelToken)
			default:
			}
		})
	}
}

func TestServiceLoginFollowsSafePasswordRedirects(t *testing.T) {
	for _, test := range []struct {
		status int
		method string
	}{
		{status: http.StatusMovedPermanently, method: http.MethodGet},
		{status: http.StatusFound, method: http.MethodGet},
		{status: http.StatusSeeOther, method: http.MethodGet},
		{status: http.StatusTemporaryRedirect, method: http.MethodPost},
		{status: http.StatusPermanentRedirect, method: http.MethodPost},
	} {
		t.Run(http.StatusText(test.status), func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.passwordRedirectURL = fixture.server.URL + "/password-redirect"
			fixture.passwordRedirectStatus = test.status
			fixture.passwordRedirectMethod = test.method
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, err := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if err != nil {
				t.Fatal(err)
			}
			if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
				t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
			}
		})
	}
}

func TestServiceLoginFollowsPasswordRedirectToMFAChallenge(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	const secret = "JBSWY3DPEHPK3PXP"
	wantTOTP, err := GenerateTOTP(secret, fixedNow)
	if err != nil {
		t.Fatal(err)
	}
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.passwordRedirectURL = fixture.server.URL + "/mfa-challenge/totp-factor?factor_type=totp&mfa_request_id=mfa-request"
	fixture.passwordRedirectStatus = http.StatusFound
	fixture.wantTOTP = wantTOTP
	service := newTestWebService(fixture.options(fixedNow))
	credential, err := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.LifecycleState != LifecycleActive {
		t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
	}
	fixture.mu.Lock()
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if mfaVerifyCalls != 1 {
		t.Fatalf("MFA verify calls = %d, want 1", mfaVerifyCalls)
	}
}

func TestServiceLoginPreservesMFAPOSTAcrossSameOriginRedirects(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
			const secret = "JBSWY3DPEHPK3PXP"
			wantTOTP, err := GenerateTOTP(secret, fixedNow)
			if err != nil {
				t.Fatal(err)
			}
			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.authorizeResponseBody = `{
				"continue_url":"/mfa-challenge/totp-factor",
				"page":{"type":"mfa_challenge","payload":{
					"mfa_request_id":"mfa-request",
					"mfa_factors":[{"type":"totp","id":"totp-factor"}]
				}}
			}`
			fixture.mfaRedirectURL = fixture.server.URL + "/mfa-verify-follow"
			fixture.mfaRedirectStatus = status
			fixture.wantTOTP = wantTOTP
			service := newTestWebService(fixture.options(fixedNow))
			credential, err := service.Login(t.Context(), LoginInput{
				Email:      "person@example.com",
				Password:   "correct-password",
				TOTPSecret: secret,
			})
			if err != nil {
				t.Fatal(err)
			}
			if credential.LifecycleState != LifecycleActive {
				t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
			}
			fixture.mu.Lock()
			mfaVerifyCalls := fixture.mfaVerifyCalls
			fixture.mu.Unlock()
			if mfaVerifyCalls != 2 {
				t.Fatalf("MFA verify calls = %d, want 2", mfaVerifyCalls)
			}
		})
	}
}

func TestServiceLoginPreservesAuthorizedMFAResponseAtChallengeURL(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
			const secret = "JBSWY3DPEHPK3PXP"
			wantTOTP, err := GenerateTOTP(secret, fixedNow)
			if err != nil {
				t.Fatal(err)
			}
			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.authorizeResponseBody = `{
				"continue_url":"/mfa-challenge/totp-factor",
				"page":{"type":"mfa_challenge","payload":{
					"mfa_request_id":"mfa-request",
					"mfa_factors":[{"type":"totp","id":"totp-factor"}]
				}}
			}`
			fixture.mfaRedirectURL = fixture.server.URL + "/mfa-challenge/totp-factor?mfa_request_id=mfa-request"
			fixture.mfaRedirectStatus = status
			fixture.mfaContinuationOnly = true
			fixture.wantTOTP = wantTOTP
			service := newTestWebService(fixture.options(fixedNow))
			credential, err := service.Login(t.Context(), LoginInput{
				Email:      "person@example.com",
				Password:   "correct-password",
				TOTPSecret: secret,
			})
			if err != nil {
				t.Fatal(err)
			}
			if credential.LifecycleState != LifecycleActive {
				t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
			}
			fixture.mu.Lock()
			mfaVerifyCalls := fixture.mfaVerifyCalls
			fixture.mu.Unlock()
			if mfaVerifyCalls != 2 {
				t.Fatalf("MFA verify calls = %d, want 2", mfaVerifyCalls)
			}
		})
	}
}

func TestServiceLoginPreservesAuthorizePOSTAcrossSameOriginRedirects(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.authorizeRedirectURL = fixture.server.URL + "/authorize-follow"
			fixture.authorizeRedirectStatus = status
			fixture.authorizeFollowMethod = http.MethodPost
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, err := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if err != nil {
				t.Fatal(err)
			}
			if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
				t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
			}
		})
	}
}

func TestServiceLoginPreservesAuthorizePOSTAcrossConsecutiveSameOriginRedirects(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeRedirectURL = fixture.server.URL + "/authorize-follow"
	fixture.authorizeRedirectStatus = http.StatusTemporaryRedirect
	fixture.authorizeFollowURL = fixture.server.URL + "/authorize-follow-final"
	fixture.authorizeFollowMethod = http.MethodPost
	fixture.authorizeFollowStatus = http.StatusPermanentRedirect
	service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
	credential, err := service.Login(t.Context(), LoginInput{
		Email:    "person@example.com",
		Password: "correct-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
		t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
	}
}

func TestServiceLoginSkipsAuthorizeContinueOnPasswordPage(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizePath = "/log-in/password"
	service := newTestWebService(fixture.options(fixedNow))
	credential, err := service.Login(t.Context(), LoginInput{
		Email:    "person@example.com",
		Password: "correct-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
		t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
	}
	fixture.mu.Lock()
	authorizeContinueCalls := fixture.authorizeContinueCalls
	passwordCalls := fixture.passwordCalls
	fixture.mu.Unlock()
	if authorizeContinueCalls != 0 || passwordCalls != 1 {
		t.Fatalf("authorize continue/password calls = %d/%d, want 0/1", authorizeContinueCalls, passwordCalls)
	}
}

func TestServiceLoginAcceptsPasswordEnvelopeFromAuthorizeAPI(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 20, 12, 0, 0, 0, time.UTC)
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeResponseBody = `{"continue_url":"/log-in/password","page":{"type":"login_password","payload":{}}}`
	service := newTestWebService(fixture.options(fixedNow))
	credential, err := service.Login(t.Context(), LoginInput{
		Email:    "person@example.com",
		Password: "correct-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
		t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
	}
	fixture.mu.Lock()
	authorizeContinueCalls := fixture.authorizeContinueCalls
	passwordCalls := fixture.passwordCalls
	fixture.mu.Unlock()
	if authorizeContinueCalls != 0 || passwordCalls != 1 {
		t.Fatalf("authorize continue/password calls = %d/%d, want 0/1", authorizeContinueCalls, passwordCalls)
	}
}

func TestServicePasswordTOTPSelectsPasswordFromAuthorizeVerificationPage(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	const secret = "JBSWY3DPEHPK3PXP"
	wantTOTP, errTOTP := GenerateTOTP(secret, fixedNow)
	if errTOTP != nil {
		t.Fatal(errTOTP)
	}
	fixture := newLoginFixture(t, http.StatusOK, `{
		"continue_url":"/mfa-challenge/totp-factor",
		"page":{"type":"mfa_challenge","payload":{
			"mfa_request_id":"mfa-request",
			"mfa_factors":[{"type":"totp","id":"totp-factor"}]
		}}
	}`)
	fixture.authorizePath = "/email-verification"
	fixture.wantTOTP = wantTOTP
	service := newTestWebService(fixture.options(fixedNow))
	credential, err := service.Login(t.Context(), LoginInput{
		Credential: &Credential{
			Email:       "person@example.com",
			Password:    "correct-password",
			TOTPSecret:  secret,
			LoginMethod: LoginMethodPasswordTOTP,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
		t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
	}
	fixture.mu.Lock()
	authorizeContinueCalls := fixture.authorizeContinueCalls
	passwordPageCalls := fixture.passwordPageCalls
	passwordCalls := fixture.passwordCalls
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if authorizeContinueCalls != 0 || passwordPageCalls != 1 || passwordCalls != 1 || mfaVerifyCalls != 1 {
		t.Fatalf(
			"calls = authorize_continue:%d password_page:%d password_verify:%d mfa_verify:%d, want 0/1/1/1",
			authorizeContinueCalls, passwordPageCalls, passwordCalls, mfaVerifyCalls,
		)
	}
}

func TestServiceLoginWithTOTPChallenge(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	const secret = "JBSWY3DPEHPK3PXP"
	wantTOTP, errTOTP := GenerateTOTP(secret, fixedNow)
	if errTOTP != nil {
		t.Fatal(errTOTP)
	}
	fixture := newLoginFixture(t, http.StatusOK, `{
		"continue_url":"/mfa-challenge/totp-factor",
		"page":{"type":"mfa_challenge","payload":{
			"mfa_request_id":"top-level-request",
			"factors":[{"factor_type":"totp","id":"totp-factor","metadata":{"mfa_request_id":"mfa-request"}}]
		}}
	}`)
	fixture.wantTOTP = wantTOTP
	service := newTestWebService(fixture.options(fixedNow))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: secret,
	})
	if errLogin != nil {
		t.Fatal(errLogin)
	}
	if credential.LifecycleState != LifecycleActive || credential.RefreshToken != "refresh-token" {
		t.Fatalf("credential = state %q refresh token %q", credential.LifecycleState, credential.RefreshToken)
	}
	fixture.mu.Lock()
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if mfaVerifyCalls != 1 {
		t.Fatalf("MFA verify calls = %d, want 1", mfaVerifyCalls)
	}
}

func TestServiceLoginWithDirectTOTPChallenge(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	const secret = "JBSWY3DPEHPK3PXP"
	wantTOTP, errTOTP := GenerateTOTP(secret, fixedNow)
	if errTOTP != nil {
		t.Fatal(errTOTP)
	}
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeBody = `{
		"continue_url":"/mfa-challenge/totp-factor",
		"page":{"type":"mfa_challenge","payload":{
			"factors":[{"factor_type":"totp","id":"totp-factor","mfa_request_id":"mfa-request"}]
		}}
	}`
	fixture.wantTOTP = wantTOTP
	service := newTestWebService(fixture.options(fixedNow))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: secret,
	})
	if errLogin != nil {
		t.Fatal(errLogin)
	}
	if credential.LifecycleState != LifecycleActive {
		t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
	}
	fixture.mu.Lock()
	passwordCalls := fixture.passwordCalls
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if passwordCalls != 0 || mfaVerifyCalls != 1 {
		t.Fatalf("password/MFA calls = %d/%d, want 0/1", passwordCalls, mfaVerifyCalls)
	}
}

func TestServiceLoginNormalizesRedirectedMFAHTML(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	const secret = "JBSWY3DPEHPK3PXP"
	wantTOTP, errTOTP := GenerateTOTP(secret, fixedNow)
	if errTOTP != nil {
		t.Fatal(errTOTP)
	}
	for _, test := range []struct {
		name  string
		setup func(*loginFixture)
	}{
		{
			name: "authorize continue redirect",
			setup: func(fixture *loginFixture) {
				fixture.authorizeRedirectURL = "/mfa-challenge/totp-factor?mfa_request_id=mfa-request"
			},
		},
		{
			name: "followed continuation redirect",
			setup: func(fixture *loginFixture) {
				fixture.authorizeBody = `{"continue_url":"/authorize-follow","page":{"type":"password"}}`
				fixture.authorizeFollowURL = "/mfa-challenge/totp-factor?mfa_request_id=mfa-request"
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			test.setup(fixture)
			fixture.wantTOTP = wantTOTP
			service := newTestWebService(fixture.options(fixedNow))
			credential, errLogin := service.Login(t.Context(), LoginInput{
				Email:      "person@example.com",
				Password:   "correct-password",
				TOTPSecret: secret,
			})
			if errLogin != nil {
				t.Fatal(errLogin)
			}
			if credential.LifecycleState != LifecycleActive {
				t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
			}
			fixture.mu.Lock()
			passwordCalls := fixture.passwordCalls
			mfaVerifyCalls := fixture.mfaVerifyCalls
			fixture.mu.Unlock()
			if passwordCalls != 0 || mfaVerifyCalls != 1 {
				t.Fatalf("password/MFA calls = %d/%d, want 0/1", passwordCalls, mfaVerifyCalls)
			}
		})
	}
}

func TestServiceLoginAuthorizeContinueDoesNotFollowCrossOriginRedirect(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var attackerCalls int
			attacker := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				attackerCalls++
			}))
			defer attacker.Close()

			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.authorizeRedirectURL = attacker.URL + "/capture"
			fixture.authorizeRedirectStatus = status
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, errLogin := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if errLogin == nil {
				t.Fatal("Login() succeeded, want untrusted redirect error")
			}
			authError, ok := AsAuthError(errLogin)
			if !ok || authError.Code != "oauth_redirect_untrusted" || authError.State != LifecycleInteractionRequired {
				t.Fatalf("Login() error = %#v", errLogin)
			}
			if credential.LifecycleState != LifecycleInteractionRequired {
				t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
			}
			if attackerCalls != 0 {
				t.Fatalf("cross-origin redirect received %d requests", attackerCalls)
			}
		})
	}
}

func TestServiceLoginKeepsEmailVerificationAfterPasswordInteractive(t *testing.T) {
	for _, test := range []struct {
		name  string
		setup func(*loginFixture)
	}{
		{
			name: "password verification redirect",
			setup: func(fixture *loginFixture) {
				fixture.passwordRedirectURL = "/email-verification"
				fixture.passwordRedirectStatus = http.StatusFound
			},
		},
		{
			name: "password verification envelope",
			setup: func(fixture *loginFixture) {
				fixture.passwordBody = `{"continue_url":"/email-verification","page":{"type":"email_otp_verification"}}`
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			test.setup(fixture)
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, errLogin := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if errLogin == nil {
				t.Fatal("Login() succeeded, want interaction requirement")
			}
			authError, ok := AsAuthError(errLogin)
			if !ok || authError.Code != "email_otp_required" || authError.State != LifecycleInteractionRequired {
				t.Fatalf("Login() error = %#v", errLogin)
			}
			if credential.LifecycleState != LifecycleInteractionRequired {
				t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
			}
			fixture.mu.Lock()
			passwordCalls := fixture.passwordCalls
			passwordPageCalls := fixture.passwordPageCalls
			fixture.mu.Unlock()
			if passwordCalls != 1 || passwordPageCalls != 0 {
				t.Fatalf("password/password selection calls = %d/%d, want 1/0", passwordCalls, passwordPageCalls)
			}
		})
	}
}

func TestServiceLoginDoesNotAssumeOpaqueMFAFactorIsTOTP(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizePath = "/mfa-challenge/01JY9W8K6F5N4M3P2Q1R"
	service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: "JBSWY3DPEHPK3PXP",
	})
	if errLogin == nil {
		t.Fatal("Login() succeeded, want unknown MFA interaction")
	}
	authError, ok := AsAuthError(errLogin)
	if !ok || authError.Code != "totp_factor_missing" || authError.State != LifecycleInteractionRequired {
		t.Fatalf("Login() error = %#v", errLogin)
	}
	if credential.LifecycleState != LifecycleInteractionRequired {
		t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
	}
	fixture.mu.Lock()
	passwordCalls := fixture.passwordCalls
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if passwordCalls != 0 || mfaVerifyCalls != 0 {
		t.Fatalf("password/MFA calls = %d/%d, want 0/0", passwordCalls, mfaVerifyCalls)
	}
}

func TestServiceLoginWithInitialAuthorizeTOTPEnvelope(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	const secret = "JBSWY3DPEHPK3PXP"
	wantTOTP, errTOTP := GenerateTOTP(secret, fixedNow)
	if errTOTP != nil {
		t.Fatal(errTOTP)
	}
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeResponseBody = `{
		"continue_url":"/mfa-challenge/totp-factor",
		"page":{"type":"mfa_challenge","payload":{
			"mfa_factors":[{"type":"totp","id":"totp-factor","metadata":{"mfa_request_id":"mfa-request"}}]
		}}
	}`
	fixture.wantTOTP = wantTOTP
	service := newTestWebService(fixture.options(fixedNow))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: secret,
	})
	if errLogin != nil {
		t.Fatal(errLogin)
	}
	if credential.LifecycleState != LifecycleActive {
		t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
	}
	fixture.mu.Lock()
	authorizeContinueCalls := fixture.authorizeContinueCalls
	passwordCalls := fixture.passwordCalls
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if authorizeContinueCalls != 0 || passwordCalls != 0 || mfaVerifyCalls != 1 {
		t.Fatalf("authorize/password/MFA calls = %d/%d/%d, want 0/0/1", authorizeContinueCalls, passwordCalls, mfaVerifyCalls)
	}
}

func TestParseAuthorizationEnvelopePreservesBodyMFAFactorsAtChallengeURL(t *testing.T) {
	request, err := fhttp.NewRequest(http.MethodGet, "https://auth.openai.com/mfa-challenge/opaque-factor", nil)
	if err != nil {
		t.Fatal(err)
	}
	envelope := parseAuthorizationEnvelope(&fhttp.Response{Request: request}, []byte(`{
		"page":{"type":"mfa_challenge","payload":{
			"mfa_request_id":"mfa-request",
			"factors":[{"factor_type":"totp","id":"totp-factor"}]
		}}
	}`))
	factorID, requestID := selectMFAFactor(envelope.Payload, "totp")
	if factorID != "totp-factor" || requestID != "mfa-request" {
		t.Fatalf("MFA factor/request = %q/%q", factorID, requestID)
	}
	if envelope.ContinueURL != request.URL.String() || envelope.PageType != "mfa_challenge" {
		t.Fatalf("MFA envelope navigation = %#v", envelope)
	}
}

func TestParseAuthorizationEnvelopePreservesTopLevelSessionMFAFactors(t *testing.T) {
	request, err := fhttp.NewRequest(http.MethodGet, "https://auth.openai.com/mfa-challenge/current-factor", nil)
	if err != nil {
		t.Fatal(err)
	}
	envelope := parseAuthorizationEnvelope(&fhttp.Response{Request: request}, []byte(`{
		"oai-client-auth-session":{
			"mfa_request_id":"session-request",
			"mfa_factors":[{"type":"totp","id":"session-totp"}]
		},
		"page":{"type":"mfa_challenge","payload":{}}
	}`))
	factorID, requestID := selectMFAFactor(envelope.Payload, "totp")
	if factorID != "session-totp" || requestID != "session-request" {
		t.Fatalf("MFA factor/request = %q/%q", factorID, requestID)
	}
	if envelope.ContinueURL != request.URL.String() || envelope.PageType != "mfa_challenge" {
		t.Fatalf("MFA envelope navigation = %#v", envelope)
	}
}

func TestParseAuthorizationEnvelopeMergesContinueURLAndTopLevelMFAHints(t *testing.T) {
	request, err := fhttp.NewRequest(http.MethodPost, "https://auth.openai.com/api/accounts/authorize/continue", nil)
	if err != nil {
		t.Fatal(err)
	}
	envelope := parseAuthorizationEnvelope(&fhttp.Response{Request: request}, []byte(`{
		"continue_url":"/mfa-challenge/totp-factor?mfa_request_id=url-request",
		"mfa_request_id":"body-request",
		"factor_type":"totp",
		"factor_id":"body-factor",
		"page":{"type":"mfa_challenge","payload":{}}
	}`))
	factorID, requestID := selectMFAFactor(envelope.Payload, "totp")
	if factorID != "body-factor" || requestID != "body-request" {
		t.Fatalf("MFA factor/request = %q/%q", factorID, requestID)
	}
	if !isMFAChallenge(envelope.PageType, envelope.ContinueURL) {
		t.Fatalf("MFA envelope = %#v", envelope)
	}
}

func TestParseAuthorizationEnvelopePreservesSuccessfulMFAContinuation(t *testing.T) {
	request, err := fhttp.NewRequest(http.MethodPost, "https://auth.openai.com/api/accounts/mfa/verify", nil)
	if err != nil {
		t.Fatal(err)
	}
	envelope := parseAuthorizationEnvelope(&fhttp.Response{Request: request}, []byte(`{
		"continue_url":"/api/accounts/authorize/continue"
	}`))
	if envelope.PageType != "" || envelope.ContinueURL != "/api/accounts/authorize/continue" {
		t.Fatalf("MFA success envelope = %#v", envelope)
	}
}

func TestServiceLoginWithInitialAuthorizeRedirectToTOTPHTML(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
	const secret = "JBSWY3DPEHPK3PXP"
	wantTOTP, errTOTP := GenerateTOTP(secret, fixedNow)
	if errTOTP != nil {
		t.Fatal(errTOTP)
	}
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizePath = "/mfa-challenge/totp-factor?mfa_request_id=mfa-request"
	fixture.wantTOTP = wantTOTP
	service := newTestWebService(fixture.options(fixedNow))
	credential, errLogin := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: secret,
	})
	if errLogin != nil {
		t.Fatal(errLogin)
	}
	if credential.LifecycleState != LifecycleActive {
		t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
	}
	fixture.mu.Lock()
	authorizeContinueCalls := fixture.authorizeContinueCalls
	passwordCalls := fixture.passwordCalls
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if authorizeContinueCalls != 0 || passwordCalls != 0 || mfaVerifyCalls != 1 {
		t.Fatalf("authorize/password/MFA calls = %d/%d/%d, want 0/0/1", authorizeContinueCalls, passwordCalls, mfaVerifyCalls)
	}
}

func TestServiceLoginInitialAuthorizeRedirectKeepsOtherMFAInteractive(t *testing.T) {
	for _, path := range []string{
		"/mfa-challenge/email-factor?factor_type=email&mfa_request_id=email-request",
		"/mfa-challenge/email-otp",
	} {
		t.Run(path, func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.authorizePath = path
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, errLogin := service.Login(t.Context(), LoginInput{
				Email:      "person@example.com",
				Password:   "correct-password",
				TOTPSecret: "JBSWY3DPEHPK3PXP",
			})
			if errLogin == nil {
				t.Fatal("Login() succeeded, want interaction requirement")
			}
			authError, ok := AsAuthError(errLogin)
			if !ok || authError.Code != "email_otp_required" || authError.State != LifecycleInteractionRequired {
				t.Fatalf("Login() error = %#v", errLogin)
			}
			if credential.LifecycleState != LifecycleInteractionRequired {
				t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
			}
			fixture.mu.Lock()
			mfaVerifyCalls := fixture.mfaVerifyCalls
			fixture.mu.Unlock()
			if mfaVerifyCalls != 0 {
				t.Fatalf("MFA verify calls = %d, want 0", mfaVerifyCalls)
			}
		})
	}
}

func TestServiceLoginClassifiesMFAFactorBeforeRequiringTOTPSecret(t *testing.T) {
	for _, test := range []struct {
		name       string
		factorType string
		wantCode   string
	}{
		{name: "email", factorType: "email", wantCode: "email_otp_required"},
		{name: "SMS", factorType: "sms", wantCode: "sms_otp_required"},
		{name: "passkey", factorType: "passkey", wantCode: "passkey_required"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newLoginFixture(t, http.StatusOK, "")
			fixture.authorizePath = "/mfa-challenge/factor?factor_type=" + url.QueryEscape(test.factorType)
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, errLogin := service.Login(t.Context(), LoginInput{
				Email:    "person@example.com",
				Password: "correct-password",
			})
			if errLogin == nil {
				t.Fatal("Login() succeeded, want interaction requirement")
			}
			authError, ok := AsAuthError(errLogin)
			if !ok || authError.Code != test.wantCode || authError.State != LifecycleInteractionRequired {
				t.Fatalf("Login() error = %#v, want %s", errLogin, test.wantCode)
			}
			if credential.LifecycleState != LifecycleInteractionRequired || credential.LifecycleReason != test.wantCode {
				t.Fatalf("credential lifecycle = %q/%q", credential.LifecycleState, credential.LifecycleReason)
			}
			fixture.mu.Lock()
			passwordCalls := fixture.passwordCalls
			mfaVerifyCalls := fixture.mfaVerifyCalls
			fixture.mu.Unlock()
			if passwordCalls != 0 || mfaVerifyCalls != 0 {
				t.Fatalf("password/MFA calls = %d/%d, want 0/0", passwordCalls, mfaVerifyCalls)
			}
		})
	}
}

func TestServiceLoginPermanentAccountErrorPrecedesInitialMFA(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	fixture.authorizeResponseBody = `{
		"error":{"code":"account_deactivated","message":"deleted or deactivated"},
		"continue_url":"/mfa-challenge/totp-factor",
		"page":{"type":"mfa_challenge","payload":{
			"factors":[{"factor_type":"totp","id":"totp-factor"}]
		}}
	}`
	service := newTestWebService(fixture.options(time.Date(2026, time.July, 20, 12, 0, 0, 0, time.UTC)))
	credential, err := service.Login(t.Context(), LoginInput{
		Email:      "person@example.com",
		Password:   "correct-password",
		TOTPSecret: "JBSWY3DPEHPK3PXP",
	})
	if err == nil {
		t.Fatal("Login() succeeded, want permanent account failure")
	}
	authError, ok := AsAuthError(err)
	if !ok || authError.Code != "account_deactivated" || authError.State != LifecycleDead {
		t.Fatalf("Login() error = %#v", err)
	}
	if credential.LifecycleState != LifecycleDead {
		t.Fatalf("credential lifecycle = %q", credential.LifecycleState)
	}
	fixture.mu.Lock()
	mfaVerifyCalls := fixture.mfaVerifyCalls
	fixture.mu.Unlock()
	if mfaVerifyCalls != 0 {
		t.Fatalf("MFA verify calls = %d, want 0", mfaVerifyCalls)
	}
}

func TestServiceLoginTOTPFailureClassifications(t *testing.T) {
	const challenge = `{
		"continue_url":"/mfa-challenge/totp-factor",
		"page":{"type":"mfa_challenge","payload":{
			"factors":[{"factor_type":"totp","id":"totp-factor","metadata":{"mfa_request_id":"mfa-request"}}]
		}}
	}`
	tests := []struct {
		name      string
		secret    string
		mfaStatus int
		mfaBody   string
		wantCode  string
		wantState LifecycleState
		wantCalls int
	}{
		{name: "missing secret", wantCode: "totp_required", wantState: LifecycleInteractionRequired},
		{name: "invalid local secret", secret: "not-base32!", wantCode: "invalid_totp_secret", wantState: LifecycleReauthRequired},
		{name: "rejected code", secret: "JBSWY3DPEHPK3PXP", mfaStatus: http.StatusBadRequest, mfaBody: `{"error":{"code":"invalid_code"}}`, wantCode: "invalid_totp", wantState: LifecycleReauthRequired, wantCalls: 1},
		{name: "permanent account error in success envelope", secret: "JBSWY3DPEHPK3PXP", mfaBody: `{"error":{"code":"account_deactivated","message":"deleted or deactivated"},"continue_url":"/mfa-challenge/totp-factor","page":{"type":"mfa_challenge"}}`, wantCode: "account_deactivated", wantState: LifecycleDead, wantCalls: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixedNow := time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)
			fixture := newLoginFixture(t, http.StatusOK, challenge)
			fixture.mfaStatus = test.mfaStatus
			fixture.mfaBody = test.mfaBody
			if test.secret != "" {
				fixture.wantTOTP, _ = GenerateTOTP(test.secret, fixedNow)
			}
			service := newTestWebService(fixture.options(fixedNow))
			credential, errLogin := service.Login(t.Context(), LoginInput{
				Email:      "person@example.com",
				Password:   "correct-password",
				TOTPSecret: test.secret,
			})
			if errLogin == nil {
				t.Fatal("Login() succeeded, want TOTP failure")
			}
			authError, ok := AsAuthError(errLogin)
			if !ok || authError.Code != test.wantCode || authError.State != test.wantState {
				t.Fatalf("Login() error = %#v", errLogin)
			}
			if credential.LifecycleState != test.wantState || credential.LifecycleReason != test.wantCode {
				t.Fatalf("credential lifecycle = %q/%q", credential.LifecycleState, credential.LifecycleReason)
			}
			fixture.mu.Lock()
			calls := fixture.mfaVerifyCalls
			fixture.mu.Unlock()
			if calls != test.wantCalls {
				t.Fatalf("MFA verify calls = %d, want %d", calls, test.wantCalls)
			}
		})
	}
}

func TestUnsupportedMFAFactorRequiresInteraction(t *testing.T) {
	authError := unsupportedMFAError(map[string]any{
		"factors": []any{map[string]any{"factor_type": "passkey", "id": "passkey-factor"}},
	})
	if authError.Code != "passkey_required" || authError.State != LifecycleInteractionRequired {
		t.Fatalf("unsupportedMFAError() = %#v", authError)
	}
}

func TestSelectMFAFactorAcceptsAlternateFactorLists(t *testing.T) {
	tests := []struct {
		name      string
		payload   map[string]any
		wantID    string
		wantReqID string
	}{
		{
			name: "mfa factors with type alias",
			payload: map[string]any{
				"mfa_request_id": "top-request",
				"mfa_factors": []any{map[string]any{
					"type": "totp",
					"id":   "mfa-factor",
				}},
			},
			wantID:    "mfa-factor",
			wantReqID: "top-request",
		},
		{
			name: "authenticator factor type",
			payload: map[string]any{
				"mfa_request_id": "authenticator-request",
				"factors": []any{map[string]any{
					"factor_type": "authenticator",
					"factor_id":   "authenticator-factor",
				}},
			},
			wantID:    "authenticator-factor",
			wantReqID: "authenticator-request",
		},
		{
			name: "challenge factors with metadata request",
			payload: map[string]any{
				"mfa_challenge_factors": []any{map[string]any{
					"factor_type": "totp",
					"factor_id":   "challenge-factor",
					"metadata":    map[string]any{"mfa_request_id": "metadata-request"},
				}},
			},
			wantID:    "challenge-factor",
			wantReqID: "metadata-request",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			factorID, requestID := selectMFAFactor(test.payload, "totp")
			if factorID != test.wantID || requestID != test.wantReqID {
				t.Fatalf("selectMFAFactor() = (%q, %q), want (%q, %q)", factorID, requestID, test.wantID, test.wantReqID)
			}
		})
	}
}

func TestMFAChallengeFromURLNormalizesFactorType(t *testing.T) {
	envelope, ok := mfaChallengeFromURL("https://auth.openai.com/mfa-challenge/factor-id?factor_type=authenticator&mfa_request_id=request-id")
	if !ok {
		t.Fatal("mfaChallengeFromURL() did not recognize challenge URL")
	}
	if factorType := stringValue(envelope.Payload["factor_type"]); factorType != "totp" {
		t.Fatalf("factor type = %q, want totp", factorType)
	}
	factorID, requestID := selectMFAFactor(envelope.Payload, "totp")
	if factorID != "factor-id" || requestID != "request-id" {
		t.Fatalf("selectMFAFactor() = (%q, %q)", factorID, requestID)
	}
}

func TestSelectMFAFactorKeepsFactorAndRequestFromSameCandidate(t *testing.T) {
	factorID, requestID := selectMFAFactor(map[string]any{
		"mfa_request_id": "page-request",
		"oai-client-auth-session": map[string]any{
			"mfa_request_id": "session-request",
			"mfa_factors": []any{map[string]any{
				"type": "totp",
				"id":   "session-factor",
			}},
		},
	}, "totp")
	if factorID != "session-factor" || requestID != "session-request" {
		t.Fatalf("selectMFAFactor() = (%q, %q)", factorID, requestID)
	}
}

func TestServiceLoginClassifications(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       string
		wantCode   string
		wantState  LifecycleState
		wantStatus int
	}{
		{
			name:       "invalid password",
			status:     http.StatusUnauthorized,
			body:       `{"error":{"code":"invalid_credentials","message":"Invalid credentials"}}`,
			wantCode:   "invalid_password",
			wantState:  LifecycleReauthRequired,
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "deactivated account",
			status:     http.StatusForbidden,
			body:       `{"error":{"code":"account_deactivated","message":"Account deactivated"}}`,
			wantCode:   "account_deactivated",
			wantState:  LifecycleDead,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "email interaction",
			status:     http.StatusOK,
			body:       `{"page":{"type":"email_otp_verification"},"continue_url":"/email-verification"}`,
			wantCode:   "email_otp_required",
			wantState:  LifecycleInteractionRequired,
			wantStatus: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newLoginFixture(t, test.status, test.body)
			service := newTestWebService(fixture.options(time.Date(2026, time.July, 16, 12, 0, 0, 0, time.UTC)))
			credential, err := service.Login(t.Context(), LoginInput{Email: "person@example.com", Password: "correct-password"})
			if err == nil {
				t.Fatal("Login() succeeded, want classified error")
			}
			authError, ok := AsAuthError(err)
			if !ok {
				t.Fatalf("Login() error type = %T", err)
			}
			if authError.Code != test.wantCode || authError.State != test.wantState || authError.StatusCode != test.wantStatus {
				t.Fatalf("Login() error = %#v", authError)
			}
			if credential.LifecycleState != test.wantState || credential.LifecycleReason != test.wantCode {
				t.Fatalf("credential lifecycle = %q/%q", credential.LifecycleState, credential.LifecycleReason)
			}
			fixture.mu.Lock()
			tokenCalls := fixture.tokenCalls
			fixture.mu.Unlock()
			if tokenCalls != 0 {
				t.Fatalf("token exchange calls = %d, want 0", tokenCalls)
			}
		})
	}
}

func TestPageTypeClassifications(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"totp_verification":      "totp_required",
		"email_otp_verification": "email_otp_required",
		"sms_code_verification":  "sms_otp_required",
		"passkey_verification":   "passkey_required",
		"browser_confirmation":   "browser_confirmation_required",
		"turnstile_verification": "turnstile_required",
		"arkose_challenge":       "arkose_required",
	}
	for pageType, wantCode := range tests {
		authError := classifyPageType(pageType)
		if authError == nil || authError.Code != wantCode || authError.State != LifecycleInteractionRequired {
			t.Errorf("classifyPageType(%q) = %#v", pageType, authError)
		}
	}
}

func TestParseOAuthCallbackRequiresConfiguredTargetAndState(t *testing.T) {
	const (
		redirectURL = "https://platform.openai.com/auth/callback"
		state       = "expected-state"
	)
	tests := []struct {
		name        string
		rawURL      string
		wantCode    string
		wantMatched bool
		wantError   string
	}{
		{
			name:        "valid code",
			rawURL:      redirectURL + "?code=oauth-code&state=" + state,
			wantCode:    "oauth-code",
			wantMatched: true,
		},
		{
			name:        "wrong state",
			rawURL:      redirectURL + "?code=oauth-code&state=wrong",
			wantMatched: true,
			wantError:   "invalid_state",
		},
		{
			name:        "error without state",
			rawURL:      redirectURL + "?error=access_denied",
			wantMatched: true,
			wantError:   "invalid_state",
		},
		{
			name:        "valid error",
			rawURL:      redirectURL + "?error=access_denied&state=" + state,
			wantMatched: true,
			wantError:   "access_denied",
		},
		{
			name:   "foreign host",
			rawURL: "https://attacker.example/auth/callback?code=oauth-code&state=" + state,
		},
		{
			name:   "foreign path",
			rawURL: "https://platform.openai.com/other?code=oauth-code&state=" + state,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			code, matched, authError := parseOAuthCallback(test.rawURL, redirectURL, state)
			if code != test.wantCode || matched != test.wantMatched {
				t.Fatalf("parseOAuthCallback() = %q, %v, %#v", code, matched, authError)
			}
			if test.wantError == "" && authError != nil {
				t.Fatalf("parseOAuthCallback() error = %#v", authError)
			}
			if test.wantError != "" && (authError == nil || authError.Code != test.wantError) {
				t.Fatalf("parseOAuthCallback() error = %#v, want %q", authError, test.wantError)
			}
		})
	}
}

func TestClassifyOAuthContinuationURL(t *testing.T) {
	authBaseURL := "https://auth.openai.com"
	if authError := classifyOAuthContinuationURL(authBaseURL+"/authorize/resume", authBaseURL); authError != nil {
		t.Fatalf("trusted continuation = %#v", authError)
	}
	for _, trusted := range []string{
		"https://auth.openai.com:443/authorize/resume",
		"https://AUTH.OPENAI.COM/authorize/resume",
	} {
		if authError := classifyOAuthContinuationURL(trusted, authBaseURL); authError != nil {
			t.Fatalf("default-port continuation %q = %#v", trusted, authError)
		}
	}
	if authError := classifyOAuthContinuationURL(authBaseURL+"/email-verification", authBaseURL); authError == nil || authError.Code != "email_otp_required" {
		t.Fatalf("interaction continuation = %#v", authError)
	}
	for _, untrusted := range []string{
		"https://attacker.example/continue",
		"https://auth.openai.com:444/continue",
		"http://auth.openai.com/continue",
	} {
		if authError := classifyOAuthContinuationURL(untrusted, authBaseURL); authError == nil || authError.Code != "oauth_redirect_untrusted" {
			t.Fatalf("untrusted continuation %q = %#v", untrusted, authError)
		}
	}
}

func TestSameOAuthEndpointNormalizesDefaultPorts(t *testing.T) {
	for _, test := range []struct {
		candidate string
		expected  string
		want      bool
	}{
		{candidate: "https://auth.openai.com:443/callback", expected: "https://auth.openai.com/callback", want: true},
		{candidate: "http://localhost:80/callback", expected: "http://localhost/callback", want: true},
		{candidate: "https://auth.openai.com:444/callback", expected: "https://auth.openai.com/callback", want: false},
		{candidate: "custom://auth.openai.com/callback", expected: "custom://auth.openai.com/callback", want: false},
	} {
		candidate, errCandidate := url.Parse(test.candidate)
		expected, errExpected := url.Parse(test.expected)
		if errCandidate != nil || errExpected != nil {
			t.Fatalf("parse endpoints: %v %v", errCandidate, errExpected)
		}
		if got := sameOAuthEndpoint(candidate, expected); got != test.want {
			t.Fatalf("sameOAuthEndpoint(%q, %q) = %t, want %t", test.candidate, test.expected, got, test.want)
		}
	}
}

func TestServiceAcquisitionContextUsesShorterDeadline(t *testing.T) {
	service := newTestWebService(Options{AcquisitionTimeout: 50 * time.Millisecond})
	parent, cancelParent := context.WithTimeout(context.Background(), time.Second)
	defer cancelParent()
	ctx, cancel := withAcquisitionTimeout(parent, service.LoginAcquisitionTimeout(LoginInput{}))
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("acquisition context has no deadline")
	}
	if remaining := time.Until(deadline); remaining <= 0 || remaining > 100*time.Millisecond {
		t.Fatalf("acquisition deadline remaining = %v, want configured timeout", remaining)
	}
}

func TestDeletedOrDeactivatedTextIsPermanent(t *testing.T) {
	for _, body := range []string{
		`You do not have an account because it has been deleted.`,
		`account_deactivated`,
		`account_deleted`,
	} {
		authError := classifyHTTPResponse("password_verify", http.StatusForbidden, []byte(body), LifecycleLoginPending)
		if authError == nil || authError.State != LifecycleDead || !authError.Terminal {
			t.Fatalf("classifyHTTPResponse(%q) = %#v, want permanent dead", body, authError)
		}
	}
	authError := classifyPermanentAccountPayload([]byte(`{"page":{"type":"error","payload":{"message":"account_deleted"}}}`))
	if authError == nil || authError.Code != "account_deleted" || authError.State != LifecycleDead {
		t.Fatalf("classifyPermanentAccountPayload() = %#v, want account_deleted", authError)
	}
	authError = classifyHTTPResponse("token_refresh", http.StatusServiceUnavailable, []byte(`{"error":"account_deactivated","error_description":"secret-value"}`), LifecycleActive)
	if authError == nil || authError.State != LifecycleDead || authError.Retryable || strings.Contains(authError.Error(), "secret-value") {
		t.Fatalf("classifyHTTPResponse(503 deactivated) = %#v, want safe permanent dead", authError)
	}
}

func TestSuccessfulAuthorizePageDoesNotScanPermanentErrorHelpText(t *testing.T) {
	for _, payload := range [][]byte{
		[]byte(`<html><body>Contact support if your account was deleted or deactivated.</body></html>`),
		[]byte(`{"message":"Accounts can be deleted or deactivated from settings","page":{"type":"login_password"}}`),
	} {
		if authError := classifyPermanentAccountPayload(payload); authError != nil {
			t.Fatalf("classifyPermanentAccountPayload() = %#v", authError)
		}
	}
	authError := classifyPermanentAccountPayload([]byte(`{"error":{"code":"account_deactivated","message":"account disabled"}}`))
	if authError == nil || authError.State != LifecycleDead || authError.Code != "account_deactivated" {
		t.Fatalf("structured permanent error = %#v", authError)
	}
	authError = classifyPermanentAccountPayload([]byte(`{"error":{"message":"This account was deleted or deactivated."}}`))
	if authError == nil || authError.State != LifecycleDead || authError.Code != "account_deactivated" {
		t.Fatalf("message-only structured permanent error = %#v", authError)
	}
	for _, test := range []struct {
		name     string
		payload  string
		wantCode string
	}{
		{name: "top-level deactivated", payload: `{"error":{"message":"Your account has been deactivated"}}`, wantCode: "account_deactivated"},
		{name: "page deactivated", payload: `{"page":{"type":"error","payload":{"message":"This account was deactivated"}}}`, wantCode: "account_deactivated"},
		{name: "page deleted", payload: `{"page":{"type":"error","payload":{"message":"This account was deleted"}}}`, wantCode: "account_deleted"},
		{name: "page errors array deactivated", payload: `{"page":{"type":"error","payload":{"errors":[{"code":"account_deactivated"}]}}}`, wantCode: "account_deactivated"},
		{name: "page errors array deleted message", payload: `{"page":{"type":"error","payload":{"errors":[{"message":"This account was deleted"}]}}}`, wantCode: "account_deleted"},
	} {
		t.Run(test.name, func(t *testing.T) {
			authError := classifyPermanentAccountPayload([]byte(test.payload))
			if authError == nil || authError.State != LifecycleDead || authError.Code != test.wantCode {
				t.Fatalf("classifyPermanentAccountPayload() = %#v, want %s dead", authError, test.wantCode)
			}
		})
	}
	if authError := classifyPermanentAccountPayload([]byte(`{"message":"Your account has been deactivated"}`)); authError != nil {
		t.Fatalf("generic message classified as permanent error: %#v", authError)
	}
}

func TestStructuredPermanentAccountCodePrecedesAmbiguousMessage(t *testing.T) {
	for _, test := range []struct {
		name     string
		code     string
		message  string
		wantCode string
	}{
		{name: "deleted code", code: "account_deleted", message: "deleted or deactivated", wantCode: "account_deleted"},
		{name: "deactivated code", code: "account_deactivated", message: "account was deleted", wantCode: "account_deactivated"},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload := []byte(fmt.Sprintf(`{"error":{"code":%q,"message":%q}}`, test.code, test.message))
			for name, authError := range map[string]*AuthError{
				"success payload": classifyPermanentAccountPayload(payload),
				"HTTP error":      classifyHTTPResponse("password_verify", http.StatusForbidden, payload, LifecycleLoginPending),
			} {
				if authError == nil || authError.Code != test.wantCode || authError.State != LifecycleDead {
					t.Fatalf("%s classification = %#v, want %s dead", name, authError, test.wantCode)
				}
			}
		})
	}

	nested := []byte(`{"page":{"type":"error","payload":{"code":"account_deleted","message":"account unavailable"}}}`)
	authError := classifyHTTPResponse("password_verify", http.StatusForbidden, nested, LifecycleLoginPending)
	if authError == nil || authError.Code != "account_deleted" || authError.State != LifecycleDead || authError.StatusCode != http.StatusForbidden {
		t.Fatalf("nested permanent HTTP classification = %#v, want account_deleted dead with status 403", authError)
	}
}

func TestStructuredPermanentAccountCodeOnNonErrorPageIsPermanent(t *testing.T) {
	authError := classifyPermanentAccountPayload([]byte(`{
		"page":{"type":"mfa_challenge","payload":{
			"error":{"code":"account_deactivated","message":"account unavailable"}
		}}
	}`))
	if authError == nil || authError.Code != "account_deactivated" || authError.State != LifecycleDead {
		t.Fatalf("classification = %#v, want account_deactivated dead", authError)
	}
}

func TestClassifyHTTPResponseMapsLifecycleCodesAndRedactsMessages(t *testing.T) {
	t.Parallel()
	tests := []struct {
		code      string
		wantState LifecycleState
	}{
		{code: "interaction_required", wantState: LifecycleInteractionRequired},
		{code: "reauth_required", wantState: LifecycleReauthRequired},
	}
	for _, test := range tests {
		t.Run(test.code, func(t *testing.T) {
			payload := []byte(`{"error":"` + test.code + `","error_description":"refresh_token=secret-value"}`)
			authError := classifyHTTPResponse("token_refresh", http.StatusBadRequest, payload, LifecycleActive)
			if authError == nil || authError.State != test.wantState || !authError.Terminal {
				t.Fatalf("classifyHTTPResponse() = %#v, want state %q", authError, test.wantState)
			}
			if strings.Contains(authError.Error(), "secret-value") {
				t.Fatalf("classifyHTTPResponse() leaked upstream message: %q", authError.Error())
			}
		})
	}

	temporary := classifyHTTPResponse("token_refresh", http.StatusServiceUnavailable, []byte(`{"error":"temporarily_unavailable","error_description":"access_token=secret-value"}`), LifecycleActive)
	if temporary == nil || !temporary.Retryable || strings.Contains(temporary.Error(), "secret-value") {
		t.Fatalf("temporary error = %#v, want safe retryable error", temporary)
	}

	for _, code := range []string{"access_denied", "interaction_required"} {
		_, matched, callbackError := parseOAuthCallback(
			"https://callback.example/callback?state=expected&error="+code+"&error_description=id_token%3Dsecret-value",
			"https://callback.example/callback",
			"expected",
		)
		if !matched || callbackError == nil || callbackError.State != LifecycleInteractionRequired || strings.Contains(callbackError.Error(), "secret-value") {
			t.Fatalf("OAuth callback error %q = %#v, want safe interaction-required error", code, callbackError)
		}
	}
}

func TestServiceRefreshRotation(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 16, 14, 0, 0, 0, time.UTC)
	tests := []struct {
		name        string
		response    string
		wantRefresh string
	}{
		{name: "rotated", response: `{"access_token":"ACCESS","refresh_token":"new-refresh","id_token":"new-id"}`, wantRefresh: "new-refresh"},
		{name: "not rotated", response: `{"access_token":"ACCESS"}`, wantRefresh: "old-refresh"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			expiresAt := time.Date(2026, time.July, 18, 0, 0, 0, 0, time.UTC).Unix()
			responseBody := strings.Replace(test.response, "ACCESS", testJWT(expiresAt), 1)
			server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				if request.URL.Path != "/oauth/token" {
					http.NotFound(response, request)
					return
				}
				if err := request.ParseForm(); err != nil {
					t.Errorf("ParseForm: %v", err)
				}
				if request.Form.Get("grant_type") != "refresh_token" || request.Form.Get("refresh_token") != "old-refresh" || request.Form.Get("client_id") != OAuthClientID {
					t.Errorf("refresh form = %#v", request.Form)
				}
				response.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(response, responseBody)
			}))
			defer server.Close()
			service := newTestWebService(Options{AuthBaseURL: server.URL, Rand: zeroReader{}, Now: func() time.Time { return fixedNow }})
			credential, err := service.Refresh(t.Context(), Credential{
				Type:         Provider,
				AccessToken:  "old-access",
				RefreshToken: "old-refresh",
				IDToken:      "old-id",
				Persona:      DefaultPersona(),
				Cookies:      []Cookie{},
			}, "")
			if err != nil {
				t.Fatal(err)
			}
			if credential.RefreshToken != test.wantRefresh || credential.LifecycleState != LifecycleActive {
				t.Fatalf("refresh result = token %q state %q", credential.RefreshToken, credential.LifecycleState)
			}
			if credential.Expired != "2026-07-18T00:00:00Z" || credential.LastRefreshAt != "2026-07-16T14:00:00Z" {
				t.Fatalf("refresh timestamps = %q/%q", credential.Expired, credential.LastRefreshAt)
			}
			if test.wantRefresh == "old-refresh" && credential.IDToken != "old-id" {
				t.Fatalf("missing ID token response did not preserve old value: %q", credential.IDToken)
			}
		})
	}
}

func TestServiceRefreshInvalidGrant(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		response.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(response, `{"error":"invalid_grant","error_description":"session ended"}`)
	}))
	defer server.Close()
	service := newTestWebService(Options{AuthBaseURL: server.URL})
	credential, err := service.Refresh(t.Context(), Credential{RefreshToken: "refresh", Persona: DefaultPersona()}, "")
	if err == nil {
		t.Fatal("Refresh() succeeded, want invalid_grant")
	}
	authError, ok := AsAuthError(err)
	if !ok || authError.Code != "invalid_grant" || authError.State != LifecycleReauthRequired || !authError.Terminal {
		t.Fatalf("Refresh() error = %#v", err)
	}
	if credential.LifecycleState != LifecycleReauthRequired {
		t.Fatalf("credential state = %q", credential.LifecycleState)
	}
}

func TestServiceRefreshRejectsAccountSwitch(t *testing.T) {
	expiresAt := time.Now().Add(time.Hour).Unix()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(response, `{"access_token":%q,"refresh_token":"rotated"}`, testIdentityJWT(expiresAt, "account-b", "user-b", "other@example.com"))
	}))
	defer server.Close()
	service := newTestWebService(Options{AuthBaseURL: server.URL, Rand: zeroReader{}})
	credential, errRefresh := service.Refresh(t.Context(), Credential{
		Email: "person@example.com", AccountID: "account-a", UserID: "user-a",
		AccessToken: "old-token", RefreshToken: "refresh", Persona: DefaultPersona(), LifecycleState: LifecycleActive,
	}, "")
	if errRefresh == nil {
		t.Fatal("Refresh() accepted a different account")
	}
	authError, ok := AsAuthError(errRefresh)
	if !ok || authError.Code != "identity_conflict" || !authError.Terminal || authError.State != LifecycleReauthRequired {
		t.Fatalf("Refresh() error = %#v", errRefresh)
	}
	if credential.AccountID != "account-a" || credential.AccessToken != "old-token" || credential.RefreshToken != "refresh" {
		t.Fatalf("credential changed after identity conflict: %#v", credential)
	}
}

func TestCredentialIdentityConflictsRejectsConflictingTokenEvidence(t *testing.T) {
	expiresAt := time.Now().Add(time.Hour).Unix()
	existing := &Credential{Email: "person@example.com", AccountID: "account-a", UserID: "user-a"}
	tests := []struct {
		name     string
		incoming *Credential
	}{
		{
			name: "access token conflicts with explicit session identity",
			incoming: &Credential{
				Email: "person@example.com", AccountID: "account-a", UserID: "user-a",
				AccessToken: testIdentityJWT(expiresAt, "account-b", "user-b", "other@example.com"),
			},
		},
		{
			name: "id token conflicts with access token",
			incoming: &Credential{
				AccessToken: testIdentityJWT(expiresAt, "account-a", "user-a", "person@example.com"),
				IDToken:     testIdentityJWT(expiresAt, "account-b", "user-b", "other@example.com"),
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if !credentialIdentityConflicts(existing, test.incoming) {
				t.Fatal("credentialIdentityConflicts() = false, want conflicting independent evidence rejected")
			}
		})
	}
}

func TestServiceRefreshSession(t *testing.T) {
	fixedNow := time.Date(2026, time.July, 19, 12, 0, 0, 0, time.UTC)
	expiresAt := fixedNow.Add(2 * time.Hour).Unix()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/set-session" {
			http.SetCookie(response, &http.Cookie{Name: "next-auth.session-token", Value: "session-value", Path: "/", HttpOnly: true})
			response.WriteHeader(http.StatusNoContent)
			return
		}
		if request.URL.Path != "/api/auth/session" || request.URL.Query().Get("refresh") != "true" {
			http.NotFound(response, request)
			return
		}
		if cookie, err := request.Cookie("next-auth.session-token"); err != nil || cookie.Value != "session-value" {
			t.Errorf("session cookie = %#v, err = %v", cookie, err)
		}
		http.SetCookie(response, &http.Cookie{Name: "next-auth.session-token", Value: "rotated", Path: "/", Secure: false})
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{"accessToken":"`+testJWT(expiresAt)+`","expires":"ignored","user":{"id":"user-a","email":"person@example.com"},"account":{"id":"account-a","planType":"team"}}`)
	}))
	defer server.Close()
	seedClient, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, _, err := seedClient.DoFollow(t.Context(), http.MethodGet, server.URL+"/set-session", nil, nil)
	if err != nil || response.StatusCode != http.StatusNoContent {
		t.Fatalf("seed session cookie: status=%v err=%v", response, err)
	}
	cookies := seedClient.ExportCookies()
	seedClient.CloseIdleConnections()
	service := newTestWebService(Options{SessionBaseURL: server.URL, Rand: zeroReader{}, Now: func() time.Time { return fixedNow }})
	credential, err := service.RefreshSession(t.Context(), Credential{
		AccessToken:     "old",
		RefreshStrategy: RefreshStrategyChatGPTSession,
		Persona:         DefaultPersona(),
		Cookies:         cookies,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if credential.Email != "person@example.com" || credential.AccountID != "account-a" || credential.UserID != "user-a" || credential.PlanType != "team" {
		t.Fatalf("session identity = %#v", credential)
	}
	if credential.RefreshStrategy != RefreshStrategyChatGPTSession || credential.LifecycleState != LifecycleActive {
		t.Fatalf("session state = %q/%q", credential.RefreshStrategy, credential.LifecycleState)
	}
	if credential.Expired != time.Unix(expiresAt, 0).UTC().Format(time.RFC3339) || credential.LastRefreshAt != fixedNow.Format(time.RFC3339) {
		t.Fatalf("session timestamps = %q/%q", credential.Expired, credential.LastRefreshAt)
	}
}

func TestServiceRefreshSessionDoesNotSendDirectCookieBesideChunks(t *testing.T) {
	expiresAt := time.Now().Add(2 * time.Hour).Unix()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/api/auth/session" {
			http.NotFound(response, request)
			return
		}
		if cookie, errCookie := request.Cookie("next-auth.session-token"); errCookie == nil || cookie != nil {
			t.Errorf("unexpected direct session cookie = %#v, err = %v", cookie, errCookie)
		}
		first, errFirst := request.Cookie("next-auth.session-token.0")
		second, errSecond := request.Cookie("next-auth.session-token.1")
		if errFirst != nil || errSecond != nil || first.Value != "chunk-a" || second.Value != "chunk-b" {
			t.Errorf("chunked session cookies = %#v/%#v, errors = %v/%v", first, second, errFirst, errSecond)
		}
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{"accessToken":"`+testJWT(expiresAt)+`","user":{"id":"user-a","email":"person@example.com"},"account":{"id":"account-a"}}`)
	}))
	defer server.Close()

	serverURL, errURL := url.Parse(server.URL)
	if errURL != nil {
		t.Fatal(errURL)
	}
	cookie := func(name, value string) Cookie {
		return Cookie{Name: name, Value: value, Host: serverURL.Host, Path: "/", HTTPOnly: true}
	}
	cookies := []Cookie{
		cookie("next-auth.session-token.0", "chunk-a"),
		cookie("next-auth.session-token.1", "chunk-b"),
		cookie("next-auth.session-token", "chunk-achunk-b"),
	}
	service := newTestWebService(Options{SessionBaseURL: server.URL, Rand: zeroReader{}})
	credential, errRefresh := service.RefreshSession(t.Context(), Credential{
		AccessToken:     "old",
		RefreshStrategy: RefreshStrategyChatGPTSession,
		Persona:         DefaultPersona(),
		Cookies:         cookies,
	}, "")
	if errRefresh != nil {
		t.Fatal(errRefresh)
	}
	if credential.SessionToken != "chunk-achunk-b" {
		t.Fatalf("session token = %q", credential.SessionToken)
	}
	for _, cookie := range credential.Cookies {
		if cookie.Name == "next-auth.session-token" {
			t.Fatal("direct session cookie was persisted after refresh")
		}
	}
}

func TestServiceRefreshSessionCloudflareChallengeIsTransient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/api/auth/session" {
			http.NotFound(response, request)
			return
		}
		response.Header().Set("Content-Type", "text/html")
		response.Header().Set("CF-Mitigated", "challenge")
		response.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(response, `<html><title>Just a moment...</title><script src="/cdn-cgi/challenge-platform/x"></script></html>`)
	}))
	defer server.Close()
	cookies, errCookies := ParseCookieHeader("next-auth.session-token=session-value", server.URL)
	if errCookies != nil {
		t.Fatal(errCookies)
	}
	service := newTestWebService(Options{SessionBaseURL: server.URL, Rand: zeroReader{}})
	credential, errRefresh := service.RefreshSession(t.Context(), Credential{
		AccessToken: "old-token", RefreshStrategy: RefreshStrategyChatGPTSession,
		Persona: DefaultPersona(), Cookies: cookies, LifecycleState: LifecycleActive,
	}, "")
	if errRefresh == nil {
		t.Fatal("RefreshSession() error = nil")
	}
	authError, ok := AsAuthError(errRefresh)
	if !ok || authError.Code != "cloudflare_challenge" || authError.State != LifecycleActive ||
		!authError.Retryable || authError.Terminal {
		t.Fatalf("RefreshSession() error = %#v", errRefresh)
	}
	if credential == nil || credential.LifecycleState == LifecycleDead {
		t.Fatalf("Cloudflare challenge marked credential dead: %#v", credential)
	}
}

func TestServiceRefreshSessionForbiddenWithoutChallengeIsExpired(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/api/auth/session" {
			http.NotFound(response, request)
			return
		}
		response.Header().Set("Content-Type", "application/json")
		response.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(response, `{"error":"session expired"}`)
	}))
	defer server.Close()
	cookies, errCookies := ParseCookieHeader("next-auth.session-token=session-value", server.URL)
	if errCookies != nil {
		t.Fatal(errCookies)
	}
	service := newTestWebService(Options{SessionBaseURL: server.URL, Rand: zeroReader{}})
	credential, errRefresh := service.RefreshSession(t.Context(), Credential{
		AccessToken: "old-token", RefreshStrategy: RefreshStrategyChatGPTSession,
		Persona: DefaultPersona(), Cookies: cookies, LifecycleState: LifecycleActive,
	}, "")
	if errRefresh == nil {
		t.Fatal("RefreshSession() error = nil")
	}
	authError, ok := AsAuthError(errRefresh)
	if !ok || authError.Code != "session_expired" || authError.State != LifecycleReauthRequired ||
		authError.Retryable || !authError.Terminal {
		t.Fatalf("RefreshSession() error = %#v", errRefresh)
	}
	if credential == nil || credential.LifecycleState != LifecycleReauthRequired {
		t.Fatalf("credential = %#v", credential)
	}
}

func TestServiceRefreshSessionRejectsAccountSwitch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/api/auth/session" {
			http.NotFound(response, request)
			return
		}
		response.Header().Set("Content-Type", "application/json")
		http.SetCookie(response, &http.Cookie{Name: "next-auth.session-token", Value: "foreign-session", Path: "/"})
		_, _ = io.WriteString(response, `{"accessToken":"opaque-new-token","user":{"id":"user-b","email":"other@example.com"},"account":{"id":"account-b"}}`)
	}))
	defer server.Close()
	cookies, errCookies := ParseCookieHeader("next-auth.session-token=session-value", server.URL)
	if errCookies != nil {
		t.Fatal(errCookies)
	}
	service := newTestWebService(Options{SessionBaseURL: server.URL, Rand: zeroReader{}})
	credential, errRefresh := service.RefreshSession(t.Context(), Credential{
		Email: "person@example.com", AccountID: "account-a", UserID: "user-a",
		AccessToken: "old-token", RefreshStrategy: RefreshStrategyChatGPTSession,
		Persona: DefaultPersona(), Cookies: cookies, LifecycleState: LifecycleActive,
	}, "")
	if errRefresh == nil {
		t.Fatal("RefreshSession() accepted a different account")
	}
	authError, ok := AsAuthError(errRefresh)
	if !ok || authError.Code != "identity_conflict" || !authError.Terminal || authError.State != LifecycleReauthRequired {
		t.Fatalf("RefreshSession() error = %#v", errRefresh)
	}
	if credential.AccountID != "account-a" || credential.Email != "person@example.com" || credential.LifecycleState != LifecycleReauthRequired {
		t.Fatalf("credential = %#v", credential)
	}
	if credential.SessionToken != "session-value" {
		t.Fatal("foreign session cookie was retained after an identity conflict")
	}
}

func TestServiceRefreshMigratesBrowserIdentity(t *testing.T) {
	expiresAt := time.Date(2026, time.July, 18, 0, 0, 0, 0, time.UTC).Unix()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/oauth/token" {
			http.NotFound(response, request)
			return
		}
		_, _ = io.WriteString(response, `{"access_token":"`+testJWT(expiresAt)+`"}`)
	}))
	defer server.Close()
	authURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	service := newTestWebService(Options{AuthBaseURL: server.URL, Rand: zeroReader{}})
	credential, err := service.Refresh(t.Context(), Credential{
		RefreshToken: "refresh",
		Persona:      DefaultPersona(),
		Cookies: []Cookie{
			{Name: "oai-did", Value: "unrelated-device", Host: "evil.example", Domain: "evil.example", Path: "/"},
			{Name: "OAI-DID", Value: "case-confused-device", Host: authURL.Hostname(), Path: "/"},
			{Name: "oai-did", Value: "cookie-device", Host: authURL.Hostname(), Path: "/"},
		},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if credential.DeviceID != "cookie-device" {
		t.Fatalf("device ID = %q", credential.DeviceID)
	}
	if strings.TrimSpace(credential.SessionID) == "" {
		t.Fatal("session ID was not generated")
	}
	if got, cookieErr := credentialCookieValueForURL(credential.Cookies, server.URL, "oai-did"); cookieErr != nil || got != "cookie-device" {
		t.Fatalf("persisted oai-did = %q", got)
	}
}

func TestCredentialCookieValueForURLRejectsExpiredCookie(t *testing.T) {
	for _, cookie := range []Cookie{
		{
			Name: "oai-did", Value: "expired-device", Host: "auth.openai.com", Domain: "auth.openai.com",
			Path: "/", Expires: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano), Secure: true,
		},
		{
			Name: "oai-did", Value: "raw-expired-device", Host: "auth.openai.com", Domain: "auth.openai.com",
			Path: "/", RawExpires: time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat), Secure: true,
		},
	} {
		got, err := credentialCookieValueForURL([]Cookie{cookie}, AuthBaseURL, "oai-did")
		if err != nil {
			t.Fatal(err)
		}
		if got != "" {
			t.Fatalf("expired oai-did = %q, want empty", got)
		}
	}
}

func TestCredentialCookieValueForURLIgnoresInvalidRawExpiry(t *testing.T) {
	got, err := credentialCookieValueForURL([]Cookie{{
		Name: "oai-did", Value: "session-device", Host: "auth.openai.com", Domain: "auth.openai.com",
		Path: "/", RawExpires: "invalid", Secure: true,
	}}, AuthBaseURL, "oai-did")
	if err != nil {
		t.Fatal(err)
	}
	if got != "session-device" {
		t.Fatalf("session oai-did = %q, want session-device", got)
	}
}

func TestOAuthValuesDoNotGenerateUnusedDeviceID(t *testing.T) {
	protocol := oauthProtocol{random: bytes.NewReader(make([]byte, 96))}
	pkce, state, nonce, err := protocol.oauthValues()
	if err != nil {
		t.Fatal(err)
	}
	if pkce.CodeVerifier == "" || state == "" || nonce == "" {
		t.Fatalf("oauth values = %#v, %q, %q", pkce, state, nonce)
	}
}

func testJWT(expiresAt int64) string {
	payload, _ := json.Marshal(map[string]int64{"exp": expiresAt})
	return "e30." + base64.RawURLEncoding.EncodeToString(payload) + ".signature"
}

func testIdentityJWT(expiresAt int64, accountID, userID, email string) string {
	payload, _ := json.Marshal(map[string]any{
		"exp":   expiresAt,
		"email": email,
		"https://api.openai.com/auth": map[string]any{
			"chatgpt_account_id": accountID,
			"chatgpt_user_id":    userID,
		},
	})
	return "e30." + base64.RawURLEncoding.EncodeToString(payload) + ".signature"
}
