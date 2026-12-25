package chatgptweb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"html"
	"io"
	"mime"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"

	http "github.com/bogdanfinn/fhttp"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

const (
	passkeyVerifyPath                     = "/api/accounts/passkey/verify"
	passkeyDiagnosticResponseBodyMaxBytes = 4096
)

var passkeyCallbackURLBodyPatterns = []*regexp.Regexp{
	regexp.MustCompile(`https?://[^\s"'<>]+code=[^\s"'<>]+state=[^\s"'<>]+`),
	regexp.MustCompile(`['"]([^'"]*code=[^'"]*state=[^'"]*)['"]`),
}

type passkeyLogin struct {
	accounts *credentialLifecycle
	protocol passkeyProtocol
	random   io.Reader
	headers  loginHeaderFactory
}

type passkeyProtocol struct {
	authURL, sessionURL string
}

type passkeyCallbacks struct {
	relogin         bool
	persistWebAuthn func(context.Context, WebAuthnCredential) (WebAuthnCredential, error)
	persistAdvanced func(context.Context, AdvancedAccountSecurityCredential) (AdvancedAccountSecurityCredential, error)
}

func (p *passkeyLogin) loginWithPasskey(
	ctx context.Context,
	client *Client,
	credential *Credential,
	callbacks passkeyCallbacks,
	pendingState LifecycleState,
) (*Credential, error) {
	if credential == nil || credential.WebAuthn == nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_credential_invalid", "Passkey credential is unavailable", nil))
	}
	if errValidate := ValidateWebAuthnCredential(credential.WebAuthn); errValidate != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_credential_invalid", "Passkey credential is invalid", errValidate))
	}

	challengePayload, _, errChallenge := p.beginPasskeyLogin(ctx, client, credential, pendingState)
	if errChallenge != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, ensureAuthError(errChallenge, pendingState))
	}
	requestOptions, requestID, ok := extractPasskeyChallenge(challengePayload)
	if !ok {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_challenge_unavailable", "Passkey challenge is unavailable", nil))
	}
	assertion, errAssertion := createWebAuthnAssertion(
		credential.WebAuthn,
		requestOptions,
		func(updated WebAuthnCredential) (WebAuthnCredential, error) {
			if callbacks.persistWebAuthn == nil {
				return WebAuthnCredential{}, errors.New("Passkey counter persistence is unavailable")
			}
			return callbacks.persistWebAuthn(ctx, updated)
		},
	)
	if errAssertion != nil {
		code := "passkey_credential_invalid"
		message := "Passkey assertion could not be created"
		switch {
		case errors.Is(errAssertion, errWebAuthnStatePersistence):
			return p.accounts.loginFailure(credential, callbacks.relogin, passkeyStatePersistenceError(pendingState, "passkey_verify", errAssertion))
		case errors.Is(errAssertion, errWebAuthnCredentialNotAllowed):
			code = "passkey_credential_not_allowed"
			message = "Passkey credential is not allowed by the challenge"
		case errors.Is(errAssertion, errWebAuthnRequestOptionsInvalid):
			code = "passkey_challenge_unavailable"
			message = "Passkey challenge is invalid"
		}
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError(code, message, errAssertion))
	}

	response, payload, errVerify := client.DoJSONOnce(ctx, false, http.MethodPost,
		p.protocol.authURL+passkeyVerifyPath,
		authHeaders(p.protocol.authURL, credential.DeviceID, p.protocol.authURL+"/log-in/passkey", ""),
		map[string]any{
			"mfa_request_id":             requestID,
			"passkey_challenge_response": assertion,
			"using_conditional_ui":       false,
		})
	if errVerify != nil {
		authError := networkAuthError("passkey_verification_failed", pendingState, errVerify)
		authError.FailureStage = "passkey_verify"
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey verification", nil)
		authError.FailureStage = "passkey_verify"
		return p.accounts.loginFailure(credential, callbacks.relogin, attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.authURL+passkeyVerifyPath))
	}
	if response.StatusCode != http.StatusOK {
		authError := attachPasskeyHTTPDiagnostic(classifyPasskeyVerificationResponse(response.StatusCode, payload, pendingState), response, payload, p.protocol.authURL+passkeyVerifyPath)
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	continueURL := parseAPIEnvelope(payload).ContinueURL
	if strings.TrimSpace(continueURL) == "" {
		authError := passkeyCredentialError("passkey_verification_failed", "Passkey verification did not return a callback", nil)
		return p.accounts.loginFailure(credential, callbacks.relogin, attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.authURL+passkeyVerifyPath))
	}
	if errCallback := p.protocol.consumePasskeyCallback(ctx, client, continueURL, pendingState); errCallback != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, ensureAuthError(errCallback, pendingState))
	}
	return p.finishPasskeyLogin(ctx, client, credential, callbacks, pendingState)
}

func (p *passkeyLogin) beginPasskeyLogin(ctx context.Context, client *Client, credential *Credential, pendingState LifecycleState) ([]byte, string, error) {
	response, payload, errCSRF := client.DoFollow(ctx, http.MethodGet,
		p.protocol.sessionURL+"/api/auth/csrf",
		sessionAPIHeaders(p.protocol.sessionURL, p.protocol.sessionURL+"/"), nil)
	if errCSRF != nil {
		return nil, "", networkAuthError("passkey_challenge_unavailable", pendingState, errCSRF)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.sessionURL+"/api/auth/csrf")
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.sessionURL+"/api/auth/csrf")
	}
	csrfToken := passkeyCSRFToken(payload, client.ExportCookies(), p.protocol.sessionURL)
	if csrfToken == "" {
		return nil, "", passkeyCredentialError("passkey_challenge_unavailable", "Passkey login CSRF token is unavailable", nil)
	}
	authSessionID, errSessionID := browserprofile.GenerateDeviceID(p.random)
	if errSessionID != nil {
		return nil, "", newAuthError("random_generation_failed", pendingState, 0, false, true, "initialize Passkey login session", errSessionID)
	}
	query := url.Values{
		"prompt":                          {"login"},
		"ext-oai-did":                     {credential.DeviceID},
		"auth_session_logging_id":         {authSessionID},
		"ext-passkey-client-capabilities": {"11111"},
		"screen_hint":                     {"login"},
		"login_hint":                      {credential.Email},
	}
	form := url.Values{
		"csrfToken":   {csrfToken},
		"callbackUrl": {"/"},
		"json":        {"true"},
	}
	headers := sessionAPIHeaders(p.protocol.sessionURL, p.protocol.sessionURL+"/auth/login")
	headers["content-type"] = "application/x-www-form-urlencoded"
	response, payload, errSignin := client.DoFollow(ctx, http.MethodPost,
		p.protocol.sessionURL+"/api/auth/signin/openai?"+query.Encode(),
		headers, strings.NewReader(form.Encode()))
	if errSignin != nil {
		return nil, "", networkAuthError("passkey_challenge_unavailable", pendingState, errSignin)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.sessionURL+"/api/auth/signin/openai")
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.sessionURL+"/api/auth/signin/openai")
	}
	var signin map[string]any
	if errDecode := json.Unmarshal(payload, &signin); errDecode != nil {
		return nil, "", passkeyCredentialError("passkey_challenge_unavailable", "Passkey sign-in response is invalid", errDecode)
	}
	authURL := strings.TrimSpace(stringValue(signin["url"]))
	if authURL == "" || validateOAuthContinuationOrigin(authURL, p.protocol.authURL) != nil {
		return nil, "", passkeyCredentialError("passkey_challenge_unavailable", "Passkey sign-in response did not contain a trusted authorization URL", nil)
	}
	response, payload, errEntry := client.DoFollow(ctx, http.MethodGet, authURL, map[string]string{
		"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
		"referer":                   p.protocol.sessionURL + "/auth/login",
		"sec-fetch-dest":            "document",
		"sec-fetch-mode":            "navigate",
		"sec-fetch-site":            "cross-site",
		"sec-fetch-user":            "?1",
		"upgrade-insecure-requests": "1",
	}, nil)
	if errEntry != nil {
		return nil, "", networkAuthError("passkey_challenge_unavailable", pendingState, errEntry)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, authURL)
	}
	if credential.CredentialSchemaVersion == CredentialSchemaVersionAdvancedAccountSecurity &&
		isAdvancedSecurityAuthChallenge(payload, responseRequestURL(response)) {
		return payload, responseRequestURL(response), nil
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, authURL)
	}
	if deviceID, errCookie := credentialCookieValueForURL(client.ExportCookies(), p.protocol.authURL, "oai-did"); errCookie == nil && strings.TrimSpace(deviceID) != "" {
		credential.DeviceID = strings.TrimSpace(deviceID)
		if errSet := client.SetCookie(p.protocol.sessionURL, "oai-did", credential.DeviceID); errSet != nil {
			authError := newAuthError("cookie_initialization_failed", pendingState, 0, false, true, "synchronize Passkey device cookie", errSet)
			authError.FailureStage = "passkey_challenge"
			return nil, "", authError
		}
	}
	if _, _, ok := extractPasskeyChallenge(payload); ok {
		return payload, responseRequestURL(response), nil
	}

	sentinel, errSentinel := p.headers(client, credential.DeviceID, ResolveCredentialBrowserEnvironment(credential, ""))
	if errSentinel != nil {
		return nil, "", newAuthError("sentinel_initialization_failed", pendingState, 0, false, true, "initialize Passkey login sentinel", errSentinel)
	}
	authorizeSentinel, errToken := sentinel.Token(ctx, "authorize_continue")
	if errToken != nil {
		return nil, "", ensureAuthError(errToken, pendingState)
	}
	response, payload, errContinue := client.DoJSON(ctx, true, http.MethodPost,
		p.protocol.authURL+"/api/accounts/authorize/continue",
		authHeaders(p.protocol.authURL, credential.DeviceID, p.protocol.authURL+"/sign-in", authorizeSentinel),
		map[string]any{
			"username":    map[string]string{"value": credential.Email, "kind": "email"},
			"screen_hint": "login",
		})
	if errContinue != nil {
		return nil, "", networkAuthError("passkey_challenge_unavailable", pendingState, errContinue)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.authURL+"/api/accounts/authorize/continue")
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.authURL+"/api/accounts/authorize/continue")
	}
	return payload, responseRequestURL(response), nil
}

func (p *passkeyProtocol) consumePasskeyCallback(ctx context.Context, client *Client, rawURL string, pendingState LifecycleState) error {
	authBase, errAuth := url.Parse(p.authURL)
	sessionBase, errSession := url.Parse(p.sessionURL)
	targetURL := resolveURL(p.authURL+"/", rawURL)
	if errAuth != nil || errSession != nil || !passkeyCallbackURLAllowed(targetURL, authBase, sessionBase) {
		return passkeyCallbackError("Passkey verification returned an untrusted callback")
	}
	referer := p.authURL + "/log-in/passkey"
	callbackSeen := false
	for range 14 {
		parsedTarget, _ := url.Parse(targetURL)
		if sameOAuthEndpointOrigin(parsedTarget, sessionBase) && isPasskeyCallbackPath(parsedTarget.Path) {
			callbackSeen = true
		}
		response, payload, errCallback := client.DoNoRedirectOnce(ctx, http.MethodGet, targetURL, map[string]string{
			"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
			"referer":                   referer,
			"sec-fetch-dest":            "document",
			"sec-fetch-mode":            "navigate",
			"sec-fetch-site":            "cross-site",
			"upgrade-insecure-requests": "1",
		}, nil)
		if errCallback != nil {
			authError := networkAuthError("passkey_verification_failed", pendingState, errCallback)
			authError.FailureStage = "passkey_callback"
			return authError
		}
		if isCloudflareChallenge(response, payload) {
			authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey callback", nil)
			authError.FailureStage = "passkey_callback"
			return attachPasskeyHTTPDiagnostic(authError, response, payload, targetURL)
		}
		if response.StatusCode >= http.StatusBadRequest {
			return attachPasskeyHTTPDiagnostic(classifyPasskeyProtocolResponse(
				"passkey_callback",
				"passkey_verification_failed",
				"Passkey callback was rejected",
				response.StatusCode,
				payload,
				pendingState,
			), response, payload, targetURL)
		}
		if isChatGPTWebRedirectStatus(response.StatusCode) {
			location := strings.TrimSpace(response.Header.Get("Location"))
			if location == "" {
				return passkeyCallbackError("Passkey callback redirect is incomplete")
			}
			nextURL := resolveURL(targetURL, location)
			if !passkeyCallbackURLAllowed(nextURL, authBase, sessionBase) {
				return passkeyCallbackError("Passkey callback redirect is untrusted")
			}
			referer = targetURL
			targetURL = nextURL
			continue
		}
		parsed, _ := url.Parse(targetURL)
		if sameOAuthEndpointOrigin(parsed, sessionBase) && callbackSeen {
			return nil
		}
		continueURL := extractPasskeyCallbackContinuation(targetURL, payload)
		if continueURL == "" {
			return passkeyCallbackError("Passkey callback chain ended before the ChatGPT session")
		}
		nextURL := resolveURL(targetURL, continueURL)
		if !passkeyCallbackURLAllowed(nextURL, authBase, sessionBase) {
			return passkeyCallbackError("Passkey callback continuation is untrusted")
		}
		referer = targetURL
		targetURL = nextURL
	}
	return passkeyCallbackError("Passkey callback redirect limit exceeded")
}

func extractPasskeyCallbackContinuation(baseURL string, payload []byte) string {
	if continueURL := strings.TrimSpace(parseAPIEnvelope(payload).ContinueURL); continueURL != "" {
		return continueURL
	}
	body := strings.TrimSpace(string(payload))
	for _, pattern := range passkeyCallbackURLBodyPatterns {
		match := pattern.FindStringSubmatch(body)
		if len(match) == 0 {
			continue
		}
		candidate := match[0]
		if len(match) > 1 && strings.TrimSpace(match[1]) != "" {
			candidate = match[1]
		}
		resolved := resolveURL(baseURL, html.UnescapeString(strings.TrimSpace(candidate)))
		parsed, errParse := url.Parse(resolved)
		if errParse == nil && strings.TrimSpace(parsed.Query().Get("code")) != "" && strings.TrimSpace(parsed.Query().Get("state")) != "" {
			return resolved
		}
	}
	return ""
}

func isPasskeyCallbackPath(path string) bool {
	cleaned := strings.ToLower(strings.TrimSpace(path))
	return strings.Contains(cleaned, "/api/auth/callback/openai") || strings.HasPrefix(cleaned, "/auth/callback")
}

func passkeyCallbackError(message string) *AuthError {
	authError := passkeyCredentialError("passkey_verification_failed", message, nil)
	authError.FailureStage = "passkey_callback"
	return authError
}

func passkeyCallbackURLAllowed(rawURL string, authBase, sessionBase *url.URL) bool {
	parsed, errParse := url.Parse(strings.TrimSpace(rawURL))
	if errParse != nil || parsed == nil || parsed.User != nil || parsed.Fragment != "" {
		return false
	}
	return sameOAuthEndpointOrigin(parsed, authBase) || sameOAuthEndpointOrigin(parsed, sessionBase)
}

type passkeySessionStatePersist func(context.Context, string) *AuthError

func (p *passkeyLogin) finishPasskeyLogin(ctx context.Context, client *Client, credential *Credential, callbacks passkeyCallbacks, pendingState LifecycleState) (*Credential, error) {
	return p.finishPasskeySession(ctx, client, credential, callbacks, pendingState, func(ctx context.Context, lastUsedAt string) *AuthError {
		updatedWebAuthn := cloneWebAuthnCredential(credential.WebAuthn)
		if CompareWebAuthnLastUsedAt(updatedWebAuthn.LastUsedAt, lastUsedAt) > 0 {
			lastUsedAt = updatedWebAuthn.LastUsedAt
		}
		updatedWebAuthn.LastUsedAt = lastUsedAt
		if callbacks.persistWebAuthn == nil {
			return passkeyStatePersistenceError(pendingState, "passkey_session", nil)
		}
		persisted, errPersist := callbacks.persistWebAuthn(ctx, *updatedWebAuthn)
		if errPersist != nil {
			return passkeyStatePersistenceError(pendingState, "passkey_session", errPersist)
		}
		if errValidate := ValidateWebAuthnCredential(&persisted); errValidate != nil ||
			!WebAuthnAuthenticatorMatches(&persisted, updatedWebAuthn) ||
			persisted.SignCount < updatedWebAuthn.SignCount ||
			CompareWebAuthnLastUsedAt(persisted.LastUsedAt, updatedWebAuthn.LastUsedAt) < 0 {
			return passkeyCredentialError("passkey_credential_invalid", "Persisted Passkey state is invalid", errValidate)
		}
		credential.WebAuthn = cloneWebAuthnCredential(&persisted)
		return nil
	})
}

func (p *passkeyLogin) finishAdvancedSecurityLogin(
	ctx context.Context,
	client *Client,
	credential *Credential,
	callbacks passkeyCallbacks,
	keyIndex int,
	pendingState LifecycleState,
) (*Credential, error) {
	return p.finishPasskeySession(ctx, client, credential, callbacks, pendingState, func(ctx context.Context, lastUsedAt string) *AuthError {
		if credential.AdvancedAccountSecurity == nil || keyIndex < 0 || keyIndex >= len(credential.AdvancedAccountSecurity.Passkeys) {
			return advancedSecurityCredentialError("advanced_security_credential_invalid", "Advanced account security credential is unavailable", nil)
		}
		updatedAAS := CloneAdvancedAccountSecurityCredential(credential.AdvancedAccountSecurity)
		updatedKey := &updatedAAS.Passkeys[keyIndex].Credential
		if CompareWebAuthnLastUsedAt(updatedKey.LastUsedAt, lastUsedAt) > 0 {
			lastUsedAt = updatedKey.LastUsedAt
		}
		updatedKey.LastUsedAt = lastUsedAt
		if callbacks.persistAdvanced == nil {
			return advancedSecurityStatePersistenceError(pendingState, "advanced_security_session", nil)
		}
		persisted, errPersist := callbacks.persistAdvanced(ctx, *updatedAAS)
		if errPersist != nil {
			return advancedSecurityStatePersistenceError(pendingState, "advanced_security_session", errPersist)
		}
		if errValidate := ValidateAdvancedAccountSecurityCredential(&persisted); errValidate != nil {
			return advancedSecurityCredentialError("advanced_security_credential_invalid", "Persisted advanced account security state is invalid", errValidate)
		}
		persistedIndex := findAdvancedSecurityAuthenticator(&persisted, updatedKey)
		if persistedIndex < 0 || persisted.Passkeys[persistedIndex].Credential.SignCount < updatedKey.SignCount ||
			CompareWebAuthnLastUsedAt(persisted.Passkeys[persistedIndex].Credential.LastUsedAt, updatedKey.LastUsedAt) < 0 {
			return advancedSecurityCredentialError("advanced_security_credential_invalid", "Persisted advanced account security state is invalid", nil)
		}
		credential.AdvancedAccountSecurity = CloneAdvancedAccountSecurityCredential(&persisted)
		return nil
	})
}

func (p *passkeyLogin) finishPasskeySession(ctx context.Context, client *Client, credential *Credential, callbacks passkeyCallbacks, pendingState LifecycleState, persist passkeySessionStatePersist) (*Credential, error) {
	response, payload, errSession := client.DoNoRedirect(ctx, http.MethodGet,
		p.protocol.sessionURL+"/api/auth/session?refresh=true",
		sessionAPIHeaders(p.protocol.sessionURL, p.protocol.sessionURL+"/"), nil)
	if errSession != nil {
		authError := networkAuthError("passkey_session_invalid", pendingState, errSession)
		authError.FailureStage = "passkey_session"
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey session", nil)
		authError.FailureStage = "passkey_session"
		return p.accounts.loginFailure(credential, callbacks.relogin, attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.sessionURL+"/api/auth/session"))
	}
	if response.StatusCode != http.StatusOK {
		return p.accounts.loginFailure(credential, callbacks.relogin, attachPasskeyHTTPDiagnostic(classifyPasskeyProtocolResponse(
			"passkey_session",
			"passkey_session_invalid",
			"Passkey session is invalid",
			response.StatusCode,
			payload,
			pendingState,
		), response, payload, p.protocol.sessionURL+"/api/auth/session"))
	}
	var session sessionPayload
	if errDecode := json.Unmarshal(payload, &session); errDecode != nil || strings.TrimSpace(session.AccessToken) == "" {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_session_invalid", "Passkey session did not return an access token", errDecode))
	}
	incoming := &Credential{
		Email:       strings.TrimSpace(session.User.Email),
		AccountID:   strings.TrimSpace(session.Account.ID),
		UserID:      strings.TrimSpace(session.User.ID),
		AccessToken: strings.TrimSpace(session.AccessToken),
	}
	PopulateCredentialIdentity(credential)
	PopulateCredentialIdentity(incoming)
	if !passkeySessionIdentityMatches(credential, incoming) {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_session_invalid", "Passkey session identity could not be verified", nil))
	}
	cookies := client.ExportCookies()
	cookies, sessionToken := normalizeSessionCookies(cookies)
	if !HasSessionCookieForURL(cookies, p.protocol.sessionURL) {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_session_invalid", "Passkey session cookie is unavailable", nil))
	}

	if persist == nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyStatePersistenceError(pendingState, "passkey_session", nil))
	}
	if authError := persist(ctx, p.accounts.timestamp()); authError != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	credential.AccessToken = strings.TrimSpace(session.AccessToken)
	credential.RefreshToken = ""
	credential.IDToken = strings.TrimSpace(session.IDToken)
	credential.RefreshStrategy = RefreshStrategyChatGPTSession
	credential.CredentialMode = CredentialModeNative
	credential.Expired = tokenExpiryString(credential.AccessToken, credential.IDToken)
	if credential.Expired == "" {
		credential.Expired = strings.TrimSpace(session.Expires)
	}
	if incoming.Email != "" {
		credential.Email = incoming.Email
	}
	if incoming.AccountID != "" {
		credential.AccountID = incoming.AccountID
	}
	if incoming.UserID != "" {
		credential.UserID = incoming.UserID
	}
	if planType := strings.TrimSpace(session.Account.PlanType); planType != "" {
		credential.PlanType = planType
	}
	PopulateCredentialIdentity(credential)
	credential.Cookies = cookies
	credential.SessionToken = sessionToken
	credential.Persona = client.Persona()
	now := p.accounts.timestamp()
	credential.LastLoginAt = now
	if callbacks.relogin {
		credential.LastReloginAt = now
	}
	p.accounts.updateLifecycle(credential, LifecycleActive, "")
	return credential, nil
}

func passkeySessionIdentityMatches(expected, incoming *Credential) bool {
	if expected == nil || incoming == nil || NormalizeEmail(incoming.Email) == "" ||
		NormalizeEmail(expected.Email) != NormalizeEmail(incoming.Email) ||
		credentialIdentitySetConflicts(credentialIdentityEvidence(expected)) ||
		credentialIdentitySetConflicts(credentialIdentityEvidence(incoming)) ||
		credentialIdentityConflicts(expected, incoming) {
		return false
	}
	for _, values := range [][2]string{
		{expected.AccountID, incoming.AccountID},
		{expected.UserID, incoming.UserID},
	} {
		if strings.TrimSpace(values[0]) != "" && strings.TrimSpace(values[1]) == "" {
			return false
		}
	}
	return true
}

func extractPasskeyChallenge(payload []byte) (map[string]any, string, bool) {
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if errDecode := decoder.Decode(&decoded); errDecode != nil {
		return nil, "", false
	}
	var options map[string]any
	var requestID string
	var visit func(any)
	visit = func(value any) {
		if options != nil && requestID != "" {
			return
		}
		switch current := value.(type) {
		case map[string]any:
			if requestID == "" {
				requestID = strings.TrimSpace(stringValue(current["mfa_request_id"]))
			}
			if options == nil {
				if candidate, ok := current["passkey_request_options"].(map[string]any); ok {
					options = candidate
				}
			}
			for _, nested := range current {
				visit(nested)
			}
		case []any:
			for _, nested := range current {
				visit(nested)
			}
		}
	}
	visit(decoded)
	return options, requestID, options != nil && requestID != ""
}

func passkeyCSRFToken(payload []byte, cookies []Cookie, rawURL string) string {
	var response map[string]any
	_ = json.Unmarshal(payload, &response)
	result := strings.TrimSpace(stringValue(response["csrfToken"]))
	for _, name := range []string{
		"__Host-next-auth.csrf-token",
		"__Host-authjs.csrf-token",
		"next-auth.csrf-token",
		"authjs.csrf-token",
	} {
		value, errCookie := credentialCookieValueForURL(cookies, rawURL, name)
		if errCookie != nil || value == "" {
			continue
		}
		if decoded, errDecode := url.QueryUnescape(value); errDecode == nil {
			value = decoded
		}
		if token, _, found := strings.Cut(value, "|"); found {
			value = token
		}
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return result
}

func sessionAPIHeaders(sessionURL, referer string) map[string]string {
	return map[string]string{
		"accept":         "application/json",
		"origin":         sessionURL,
		"referer":        referer,
		"sec-fetch-dest": "empty",
		"sec-fetch-mode": "cors",
		"sec-fetch-site": "same-origin",
	}
}

func classifyPasskeyVerificationResponse(status int, payload []byte, pendingState LifecycleState) *AuthError {
	classified := classifyHTTPResponse("passkey_verify", status, payload, pendingState)
	if classified == nil {
		return passkeyProtocolStatusError(
			"passkey_verify",
			"passkey_verification_failed",
			"Passkey verification returned an unexpected response",
			status,
		)
	}
	if classified.State == LifecycleDead || classified.State == LifecycleInteractionRequired {
		return classified
	}
	if classified.Retryable {
		classified.Code = "passkey_verification_failed"
		classified.Message = "Passkey verification service is temporarily unavailable"
		return classified
	}
	code, message := responseError(payload)
	normalized := strings.ToLower(code + " " + message)
	resultCode := "passkey_verification_failed"
	if strings.Contains(normalized, "not_allowed") || strings.Contains(normalized, "not allowed") || strings.Contains(normalized, "credential") {
		resultCode = "passkey_credential_not_allowed"
	}
	authError := passkeyCredentialError(resultCode, "Passkey credential was rejected", nil)
	authError.Status = status
	authError.StatusCode = status
	authError.FailureStage = "passkey_verify"
	return authError
}

func attachPasskeyHTTPDiagnostic(authError *AuthError, response *http.Response, payload []byte, fallbackURL string) *AuthError {
	if authError == nil {
		return nil
	}
	authError.ResponseBytes = int64(len(payload))
	if code, _ := responseError(payload); code != "" {
		authError.DiagnosticCode = SafeDiagnosticCode(code)
	}
	if authError.DiagnosticCode == "" {
		authError.DiagnosticCode = SafeDiagnosticCode(authError.Code)
	}
	if json.Valid(payload) {
		authError.ResponseType = "json"
	} else if len(payload) == 0 {
		authError.ResponseType = "empty"
	} else if utf8.Valid(payload) {
		authError.ResponseType = "text"
	} else {
		authError.ResponseType = "binary"
	}
	rawURL := strings.TrimSpace(fallbackURL)
	if response != nil {
		if response.StatusCode > 0 {
			authError.Status = response.StatusCode
			authError.StatusCode = response.StatusCode
		}
		if response.Header != nil {
			authError.ContentType = safePasskeyDiagnosticContentType(response.Header.Get("Content-Type"))
			authError.CFRay = safePasskeyDiagnosticToken(response.Header.Get("cf-ray"), 128)
		}
		if response.Request != nil && response.Request.URL != nil {
			rawURL = response.Request.URL.String()
		}
		authError.Cloudflare = isCloudflareChallenge(response, payload)
	}
	if authError.ResponseType == "text" && authError.ContentType == "text/html" {
		authError.ResponseType = "html"
	}
	authError.ResponseBody, authError.ResponseBodyTruncated = boundedPasskeyDiagnosticResponseBody(payload, authError.ResponseType)
	authError.TargetHost, authError.TargetPath = safePasskeyDiagnosticTarget(rawURL)
	return authError
}

func boundedPasskeyDiagnosticResponseBody(payload []byte, responseType string) (string, bool) {
	if len(payload) == 0 || responseType == "binary" {
		return "", false
	}
	value := strings.ToValidUTF8(string(payload), "\uFFFD")
	if len(value) <= passkeyDiagnosticResponseBodyMaxBytes {
		return value, false
	}
	value = value[:passkeyDiagnosticResponseBodyMaxBytes]
	for len(value) > 0 && !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value, true
}

func safePasskeyDiagnosticContentType(value string) string {
	mediaType, _, errParse := mime.ParseMediaType(strings.TrimSpace(value))
	if errParse != nil {
		mediaType = strings.TrimSpace(strings.SplitN(value, ";", 2)[0])
	}
	return safePasskeyDiagnosticToken(strings.ToLower(mediaType), 128)
}

func safePasskeyDiagnosticToken(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit > 0 && len(value) > limit {
		value = value[:limit]
	}
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' || strings.ContainsRune("._-/", character) {
			continue
		}
		return ""
	}
	return value
}

func safePasskeyDiagnosticTarget(rawURL string) (string, string) {
	parsed, errParse := url.Parse(strings.TrimSpace(rawURL))
	if errParse != nil || parsed == nil {
		return "", ""
	}
	host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
	if host != "auth.openai.com" && host != "chatgpt.com" {
		return "", ""
	}
	path := parsed.EscapedPath()
	if path == "" {
		path = "/"
	}
	if len(path) > 128 {
		path = path[:128]
	}
	return host, path
}

func classifyPasskeyChallengeResponse(status int, payload []byte, pendingState LifecycleState) *AuthError {
	return classifyPasskeyProtocolResponse(
		"passkey_challenge",
		"passkey_challenge_unavailable",
		"Passkey challenge could not be acquired",
		status,
		payload,
		pendingState,
	)
}

func classifyPasskeyProtocolResponse(stage, code, message string, status int, payload []byte, defaultState LifecycleState) *AuthError {
	if status == http.StatusOK {
		return nil
	}
	classified := classifyHTTPResponse(stage, status, payload, defaultState)
	if classified == nil {
		return passkeyProtocolStatusError(stage, code, message, status)
	}
	if classified.State == LifecycleDead || classified.State == LifecycleInteractionRequired {
		return classified
	}
	if classified.Retryable {
		classified.Code = code
		classified.Message = message
		return classified
	}
	authError := passkeyCredentialError(code, message, nil)
	authError.Status = status
	authError.StatusCode = status
	authError.FailureStage = stage
	return authError
}

func passkeyProtocolStatusError(stage, code, message string, status int) *AuthError {
	authError := passkeyCredentialError(code, message, nil)
	authError.Status = status
	authError.StatusCode = status
	authError.FailureStage = stage
	return authError
}

func passkeyStatePersistenceError(state LifecycleState, stage string, cause error) *AuthError {
	authError := newAuthError(
		"passkey_state_persist_failed",
		state,
		0,
		true,
		false,
		"Passkey state could not be persisted",
		cause,
	)
	authError.FailureStage = stage
	return authError
}

func passkeyCredentialError(code, message string, cause error) *AuthError {
	authError := newAuthError(code, LifecycleReauthRequired, 0, false, true, message, cause)
	authError.FailureStage = loginFailureStage(code)
	return authError
}

func sameOAuthEndpointOrigin(left, right *url.URL) bool {
	if left == nil || right == nil {
		return false
	}
	return strings.EqualFold(left.Scheme, right.Scheme) && strings.EqualFold(left.Host, right.Host)
}
