package chatgptweb

import (
	"context"
	"net/http"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

type authorizationFlow struct {
	protocol oauthProtocol
	headers  loginHeaderFactory
	checks   verificationClient
}

// One attempt, one browser. Only the coordinator may publish an account.
// A challenge receives only the material for the selected method.
type loginAuthorization struct {
	client                 *Client
	method                 LoginMethod
	pending                LifecycleState
	deviceID, state, email string
	sentinel               loginHeaders
	password, totpSecret   string
	mailbox                *api798MailboxSession
	beginObserver          SentinelObserverStarter
}

type authorizationPage struct {
	envelope apiEnvelope
	location string
	status   int
	code     string
}

type authorizationStep string

const (
	initialPage    authorizationStep = "authorize"
	continuedPage  authorizationStep = "authorize_continue"
	redirectedPage authorizationStep = "authorize_redirect"
)

// Verification and redirects have access to the state but never the verifier.
func (f *authorizationFlow) exchange(ctx context.Context, a *loginAuthorization, identity BrowserEnvironmentIdentity) (tokenPayload, *AuthError) {
	pkce, state, nonce, err := f.protocol.oauthValues()
	if err != nil {
		return tokenPayload{}, newAuthError("random_generation_failed", a.pending, 0, false, true, "initialize OAuth request", err)
	}
	a.state = state
	a.sentinel, err = f.headers(a.client, a.deviceID, identity)
	if err != nil {
		return tokenPayload{}, newAuthError("sentinel_initialization_failed", a.pending, 0, false, true, "initialize sentinel", err)
	}
	target := f.protocol.authorizeURL(a.email, a.deviceID, state, nonce, pkce.CodeChallenge)
	code, failure := f.authorize(ctx, a, target)
	if failure != nil {
		return tokenPayload{}, failure
	}
	if err := ctx.Err(); err != nil {
		return tokenPayload{}, networkAuthError("token_exchange_network_error", a.pending, err)
	}
	return f.protocol.exchangeCode(ctx, a.client, code, pkce.CodeVerifier)
}

func (f *authorizationFlow) authorize(ctx context.Context, a *loginAuthorization, authorizeURL string) (string, *AuthError) {
	issuedAt := f.checks.now().Add(-api798MailClockSkew)
	response, payload, err := a.client.DoFollowOnce(ctx, http.MethodGet, authorizeURL, map[string]string{
		"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
		"referer":                   redirectOrigin(f.protocol.redirectURL) + "/",
		"sec-fetch-dest":            "document",
		"sec-fetch-mode":            "navigate",
		"sec-fetch-site":            "cross-site",
		"sec-fetch-user":            "?1",
		"upgrade-insecure-requests": "1",
	}, nil)
	if err != nil {
		return "", networkAuthError("authorize_network_error", a.pending, err)
	}
	page, failure := f.readPage(ctx, a, initialPage, response, payload, issuedAt)
	if failure != nil || page.code != "" {
		return page.code, failure
	}
	code, matched, failure := f.protocol.authorizationRedirect(a.method, a.state, page.location, page.envelope)
	if matched || failure != nil {
		return code, failure
	}

	proceed, failure := classifyAuthorizeNavigation(page.location)
	if failure != nil && !a.recognizesChallenge(page.envelope) {
		return "", failure
	}
	if proceed {
		page, failure = f.advance(ctx, a, issuedAt)
		if failure != nil || page.code != "" {
			return page.code, failure
		}
	}
	return f.completeLoginChallenge(ctx, a, page.envelope, page.status)
}

func (a *loginAuthorization) recognizesChallenge(e apiEnvelope) bool {
	return isPasswordChallenge(e.PageType, e.ContinueURL) ||
		isMFAChallenge(e.PageType, e.ContinueURL) ||
		a.method == LoginMethodAPI798 && isEmailOTPChallenge(e.PageType, e.ContinueURL)
}

// Only a continuation page may lead to the additional navigation. The
// same issuance time and callback state apply to all three page origins.
func (f *authorizationFlow) advance(ctx context.Context, a *loginAuthorization, issuedAt time.Time) (authorizationPage, *AuthError) {
	authorizeSentinel, err := a.sentinel.Token(ctx, "authorize_continue")
	if err != nil {
		return authorizationPage{}, ensureAuthError(err, a.pending)
	}
	response, payload, err := a.client.DoJSON(ctx, false, http.MethodPost,
		f.protocol.authURL+"/api/accounts/authorize/continue",
		authHeaders(f.protocol.authURL, a.deviceID, f.protocol.authURL+"/sign-in", authorizeSentinel),
		map[string]any{
			"username":    map[string]string{"value": a.email, "kind": "email"},
			"screen_hint": "login",
		})
	if err != nil {
		return authorizationPage{}, networkAuthError("authorize_continue_network_error", a.pending, err)
	}
	response, payload, authorizationCode, redirectError := f.protocol.followAuthorizationRedirects(
		ctx, a.client, response, payload, a.state, a.pending,
	)
	if redirectError != nil {
		return authorizationPage{}, ensureAuthError(redirectError, a.pending)
	}
	if authorizationCode != "" {
		return authorizationPage{code: authorizationCode}, nil
	}
	page, failure := f.readPage(ctx, a, continuedPage, response, payload, issuedAt)
	if failure != nil || page.code != "" {
		return page, failure
	}
	e := page.envelope
	if e.ContinueURL == "" || isMFAChallenge(e.PageType, e.ContinueURL) {
		return page, nil
	}

	next, body, code, followErr := f.protocol.openAuthorizationPage(ctx, a.client, e.ContinueURL, a.state, a.pending)
	if followErr != nil {
		return authorizationPage{}, ensureAuthError(followErr, a.pending)
	}
	if code != "" {
		return authorizationPage{code: code}, nil
	}
	return f.readPage(ctx, a, redirectedPage, next, body, issuedAt)
}

// Preserve callback ordering. A continuation can finish immediately.
// The initial page also checks the envelope's continuation URL in authorize.
// A followed redirect must first pass page selection and classification.
func (f *authorizationFlow) readPage(ctx context.Context, a *loginAuthorization, step authorizationStep, response *fhttp.Response, payload []byte, issuedAt time.Time) (authorizationPage, *AuthError) {
	if err := classifyHTTPResponse(string(step), response.StatusCode, payload, a.pending); err != nil {
		return authorizationPage{}, err
	}
	if err := classifyPermanentAccountPayload(payload); err != nil {
		return authorizationPage{}, err
	}
	location := responseRequestURL(response)
	if step == continuedPage {
		if code, ok, failure := parseOAuthCallback(location, f.protocol.redirectURL, a.state); ok {
			return authorizationPage{code: code}, failure
		}
	}
	envelope := parseAuthorizationEnvelope(response, payload)
	if a.method == LoginMethodAPI798 {
		readyAt, ready, failure := f.checks.ensureAPI798EmailOTPChallenge(ctx, a.client, a.mailbox, envelope, location, issuedAt, a.pending)
		if failure != nil {
			return authorizationPage{}, failure
		}
		if ready {
			code, failure := f.completeAPI798EmailOTPAttempt(ctx, a, readyAt, DefaultAPI798OTPAttempts)
			return authorizationPage{code: code}, failure
		}
	}
	selected, _, e, code, err := f.protocol.selectPasswordLoginPage(ctx, a.client, a.method, response, payload, envelope, a.state, a.pending)
	if err != nil {
		return authorizationPage{}, ensureAuthError(err, a.pending)
	}
	if code != "" {
		return authorizationPage{code: code}, nil
	}
	if !isMFAChallenge(e.PageType, e.ContinueURL) {
		if failure := classifyPageType(e.PageType); failure != nil {
			if a.method == LoginMethodAPI798 && failure.Code == "passkey_required" {
				failure = api798AuthError("api798_email_otp_unavailable", selected.StatusCode, false, true, "authorize", nil)
			}
			return authorizationPage{}, failure
		}
	}
	page := authorizationPage{envelope: e, location: responseRequestURL(selected), status: selected.StatusCode}
	if step == redirectedPage {
		if code, ok, failure := parseOAuthCallback(page.location, f.protocol.redirectURL, a.state); ok {
			return authorizationPage{code: code}, failure
		}
	}
	return page, nil
}

// Check callbacks on both the response and the continuation before
// allowing a subsequent navigation. All callbacks share the same state.
func (p *oauthProtocol) authorizationRedirect(method LoginMethod, state, requestURL string, envelope apiEnvelope) (string, bool, *AuthError) {
	if requestURL != "" {
		if code, matched, err := parseOAuthCallback(requestURL, p.redirectURL, state); matched {
			return code, true, err
		}
	}
	if envelope.ContinueURL == "" {
		return "", false, nil
	}
	continueURL := resolveURL(p.authURL, envelope.ContinueURL)
	if code, matched, err := parseOAuthCallback(continueURL, p.redirectURL, state); matched {
		return code, true, err
	}
	if !isMFAChallenge(envelope.PageType, envelope.ContinueURL) &&
		!(method == LoginMethodAPI798 && isEmailOTPChallenge(envelope.PageType, envelope.ContinueURL)) {
		if authError := classifyOAuthContinuationURL(continueURL, p.authURL); authError != nil {
			authError.FailureStage = "authorize"
			return "", false, authError
		}
	}
	return "", false, nil
}
