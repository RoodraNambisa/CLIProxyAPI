package chatgptweb

import (
	"context"
	"encoding/json"
	"html"
	"io"
	"net/url"
	"regexp"
	"strings"

	http "github.com/bogdanfinn/fhttp"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

type passkeyProtocol struct {
	authURL, sessionURL string
	random              io.Reader
}

var passkeyCallbackURLBodyPatterns = []*regexp.Regexp{
	regexp.MustCompile(`https?://[^\s"'<>]+code=[^\s"'<>]+state=[^\s"'<>]+`),
	regexp.MustCompile(`['"]([^'"]*code=[^'"]*state=[^'"]*)['"]`),
}

func (p *passkeyProtocol) signInURL(ctx context.Context, client *Client, deviceID, email string, pendingState LifecycleState) (string, *AuthError) {
	response, payload, errCSRF := client.DoFollow(ctx, http.MethodGet,
		p.sessionURL+"/api/auth/csrf",
		sessionAPIHeaders(p.sessionURL, p.sessionURL+"/"), nil)
	if errCSRF != nil {
		return "", networkAuthError("passkey_challenge_unavailable", pendingState, errCSRF)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.sessionURL+"/api/auth/csrf")
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.sessionURL+"/api/auth/csrf")
	}
	csrfToken := passkeyCSRFToken(payload, client.ExportCookies(), p.sessionURL)
	if csrfToken == "" {
		return "", passkeyCredentialError("passkey_challenge_unavailable", "Passkey login CSRF token is unavailable", nil)
	}
	authSessionID, errSessionID := browserprofile.GenerateDeviceID(p.random)
	if errSessionID != nil {
		return "", newAuthError("random_generation_failed", pendingState, 0, false, true, "initialize Passkey login session", errSessionID)
	}
	query := url.Values{
		"prompt":                          {"login"},
		"ext-oai-did":                     {deviceID},
		"auth_session_logging_id":         {authSessionID},
		"ext-passkey-client-capabilities": {"11111"},
		"screen_hint":                     {"login"},
		"login_hint":                      {email},
	}
	form := url.Values{
		"csrfToken":   {csrfToken},
		"callbackUrl": {"/"},
		"json":        {"true"},
	}
	headers := sessionAPIHeaders(p.sessionURL, p.sessionURL+"/auth/login")
	headers["content-type"] = "application/x-www-form-urlencoded"
	response, payload, errSignin := client.DoFollow(ctx, http.MethodPost,
		p.sessionURL+"/api/auth/signin/openai?"+query.Encode(),
		headers, strings.NewReader(form.Encode()))
	if errSignin != nil {
		return "", networkAuthError("passkey_challenge_unavailable", pendingState, errSignin)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.sessionURL+"/api/auth/signin/openai")
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.sessionURL+"/api/auth/signin/openai")
	}
	var signin map[string]any
	if errDecode := json.Unmarshal(payload, &signin); errDecode != nil {
		return "", passkeyCredentialError("passkey_challenge_unavailable", "Passkey sign-in response is invalid", errDecode)
	}
	authURL := strings.TrimSpace(stringValue(signin["url"]))
	if authURL == "" || validateOAuthContinuationOrigin(authURL, p.authURL) != nil {
		return "", passkeyCredentialError("passkey_challenge_unavailable", "Passkey sign-in response did not contain a trusted authorization URL", nil)
	}
	return authURL, nil
}

func (p *passkeyProtocol) entry(ctx context.Context, client *Client, authURL string, pendingState LifecycleState) (*http.Response, []byte, *AuthError) {
	response, payload, errEntry := client.DoFollow(ctx, http.MethodGet, authURL, map[string]string{
		"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
		"referer":                   p.sessionURL + "/auth/login",
		"sec-fetch-dest":            "document",
		"sec-fetch-mode":            "navigate",
		"sec-fetch-site":            "cross-site",
		"sec-fetch-user":            "?1",
		"upgrade-insecure-requests": "1",
	}, nil)
	if errEntry != nil {
		return nil, nil, networkAuthError("passkey_challenge_unavailable", pendingState, errEntry)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return nil, nil, attachPasskeyHTTPDiagnostic(authError, response, payload, authURL)
	}
	return response, payload, nil
}

func (p *passkeyProtocol) continueLogin(ctx context.Context, client *Client, sentinel loginHeaders, deviceID, email string, pendingState LifecycleState) ([]byte, string, error) {
	authorizeSentinel, errToken := sentinel.Token(ctx, "authorize_continue")
	if errToken != nil {
		return nil, "", ensureAuthError(errToken, pendingState)
	}
	response, payload, errContinue := client.DoJSON(ctx, true, http.MethodPost,
		p.authURL+"/api/accounts/authorize/continue",
		authHeaders(p.authURL, deviceID, p.authURL+"/sign-in", authorizeSentinel),
		map[string]any{
			"username":    map[string]string{"value": email, "kind": "email"},
			"screen_hint": "login",
		})
	if errContinue != nil {
		return nil, "", networkAuthError("passkey_challenge_unavailable", pendingState, errContinue)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey login", nil)
		authError.FailureStage = "passkey_challenge"
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.authURL+"/api/accounts/authorize/continue")
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, p.authURL+"/api/accounts/authorize/continue")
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

func (p *passkeyProtocol) fetchSession(ctx context.Context, client *Client, pendingState LifecycleState) (sessionPayload, *AuthError) {
	response, payload, errSession := client.DoNoRedirect(ctx, http.MethodGet,
		p.sessionURL+"/api/auth/session?refresh=true",
		sessionAPIHeaders(p.sessionURL, p.sessionURL+"/"), nil)
	if errSession != nil {
		authError := networkAuthError("passkey_session_invalid", pendingState, errSession)
		authError.FailureStage = "passkey_session"
		return sessionPayload{}, authError
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey session", nil)
		authError.FailureStage = "passkey_session"
		return sessionPayload{}, attachPasskeyHTTPDiagnostic(authError, response, payload, p.sessionURL+"/api/auth/session")
	}
	if response.StatusCode != http.StatusOK {
		return sessionPayload{}, attachPasskeyHTTPDiagnostic(classifyPasskeyProtocolResponse(
			"passkey_session",
			"passkey_session_invalid",
			"Passkey session is invalid",
			response.StatusCode,
			payload,
			pendingState,
		), response, payload, p.sessionURL+"/api/auth/session")
	}
	var session sessionPayload
	if errDecode := json.Unmarshal(payload, &session); errDecode != nil || strings.TrimSpace(session.AccessToken) == "" {
		return sessionPayload{}, passkeyCredentialError("passkey_session_invalid", "Passkey session did not return an access token", errDecode)
	}
	return session, nil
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
