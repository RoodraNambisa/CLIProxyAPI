package chatgptweb

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

func (service *Service) finishLogin(ctx context.Context, client *Client, credential *Credential, relogin bool, code, verifier string) (*Credential, error) {
	tokens, authError := service.exchangeCode(ctx, client, code, verifier)
	if authError != nil {
		return service.loginFailure(credential, relogin, authError)
	}
	credential.AccessToken = tokens.AccessToken
	credential.RefreshToken = tokens.RefreshToken
	credential.IDToken = tokens.IDToken
	credential.RefreshStrategy = RefreshStrategyWebOAuthRT
	credential.CredentialMode = CredentialModeNative
	credential.Expired = tokenExpiryString(tokens.AccessToken, tokens.IDToken)
	PopulateCredentialIdentity(credential)
	credential.Cookies = client.ExportCookies()
	credential.Cookies, credential.SessionToken = normalizeSessionCookies(credential.Cookies)
	credential.Persona = client.Persona()
	now := service.timestamp()
	credential.LastLoginAt = now
	if relogin {
		credential.LastReloginAt = now
	}
	service.updateLifecycle(credential, LifecycleActive, "")
	return credential, nil
}

type tokenPayload struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	IDToken      string `json:"id_token"`
}

type sessionPayload struct {
	AccessToken string          `json:"accessToken"`
	IDToken     string          `json:"idToken"`
	Expires     string          `json:"expires"`
	Error       json.RawMessage `json:"error"`
	User        struct {
		ID    string `json:"id"`
		Email string `json:"email"`
	} `json:"user"`
	Account struct {
		ID       string `json:"id"`
		PlanType string `json:"planType"`
	} `json:"account"`
}

func (service *Service) exchangeCode(ctx context.Context, client *Client, code, verifier string) (tokenPayload, *AuthError) {
	response, payload, err := client.DoJSONOnce(ctx, false, http.MethodPost,
		service.options.AuthBaseURL+"/api/accounts/oauth/token",
		map[string]string{
			"accept":         "application/json",
			"auth0-client":   auth0Client,
			"content-type":   "application/json",
			"origin":         redirectOrigin(service.options.RedirectURL),
			"referer":        redirectOrigin(service.options.RedirectURL) + "/",
			"sec-fetch-dest": "empty",
			"sec-fetch-mode": "cors",
			"sec-fetch-site": "same-site",
		}, map[string]string{
			"client_id":     service.options.ClientID,
			"code_verifier": verifier,
			"grant_type":    "authorization_code",
			"code":          code,
			"redirect_uri":  service.options.RedirectURL,
		})
	if err != nil {
		return tokenPayload{}, networkAuthError("token_exchange_network_error", LifecycleLoginPending, err)
	}
	if authError := classifyHTTPResponse("token_exchange", response.StatusCode, payload, LifecycleLoginPending); authError != nil {
		return tokenPayload{}, authError
	}
	var tokens tokenPayload
	if err := json.Unmarshal(payload, &tokens); err != nil {
		return tokenPayload{}, newAuthError("token_response_invalid", LifecycleReauthRequired, response.StatusCode, false, true, "token endpoint returned invalid JSON", err)
	}
	tokens.AccessToken = strings.TrimSpace(tokens.AccessToken)
	tokens.RefreshToken = strings.TrimSpace(tokens.RefreshToken)
	tokens.IDToken = strings.TrimSpace(tokens.IDToken)
	if tokens.AccessToken == "" || tokens.RefreshToken == "" {
		return tokenPayload{}, newAuthError("token_response_incomplete", LifecycleReauthRequired, response.StatusCode, false, true, "token endpoint returned an incomplete credential", nil)
	}
	return tokens, nil
}

func (service *Service) followOAuthCode(ctx context.Context, client *Client, startURL, expectedState string, transientState LifecycleState) (string, error) {
	currentURL := resolveURL(service.options.AuthBaseURL, startURL)
	for range 10 {
		if code, matched, authError := parseOAuthCallback(currentURL, service.options.RedirectURL, expectedState); matched {
			if authError != nil {
				return "", authError
			}
			return code, nil
		}
		if authError := classifyOAuthContinuationURL(currentURL, service.options.AuthBaseURL); authError != nil {
			return "", authError
		}
		response, payload, err := client.DoNoRedirect(ctx, http.MethodGet, currentURL,
			authorizationNavigationHeaders(service.options.AuthBaseURL+"/log-in/password"), nil)
		if err != nil {
			return "", networkAuthError("oauth_redirect_network_error", transientState, err)
		}
		if response.StatusCode >= http.StatusBadRequest {
			if authError := classifyHTTPResponse("oauth_redirect", response.StatusCode, payload, transientState); authError != nil {
				return "", authError
			}
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		if response.StatusCode >= 300 && response.StatusCode < 400 && location != "" {
			currentURL = resolveURL(currentURL, location)
			continue
		}
		envelope := parseAPIEnvelope(payload)
		if authError := classifyPagePayload(payload); authError != nil {
			return "", authError
		}
		if envelope.ContinueURL != "" {
			currentURL = resolveURL(currentURL, envelope.ContinueURL)
			continue
		}
		return "", authorizationCompletionError("oauth_redirect", response.StatusCode, "OAuth redirect did not reach the callback")
	}
	return "", newAuthError("oauth_redirect_limit", transientState, 0, true, false, "OAuth redirect limit exceeded", nil)
}

func (service *Service) openAuthorizationPage(ctx context.Context, client *Client, startURL, expectedState string, transientState LifecycleState) (*fhttp.Response, []byte, string, error) {
	targetURL := resolveURL(service.options.AuthBaseURL, startURL)
	if code, matched, authError := parseOAuthCallback(targetURL, service.options.RedirectURL, expectedState); matched {
		if authError != nil {
			return nil, nil, "", authError
		}
		return nil, nil, code, nil
	}
	if authError := validateOAuthContinuationOrigin(targetURL, service.options.AuthBaseURL); authError != nil {
		return nil, nil, "", authError
	}
	response, payload, err := client.DoNoRedirect(ctx, http.MethodGet, targetURL,
		authorizationNavigationHeaders(service.options.AuthBaseURL+"/sign-in"), nil)
	if err != nil {
		return nil, nil, "", networkAuthError("authorize_redirect_network_error", transientState, err)
	}
	return service.followAuthorizationRedirects(ctx, client, response, payload, expectedState, transientState)
}

func (service *Service) selectPasswordLoginPage(
	ctx context.Context,
	client *Client,
	loginMethod LoginMethod,
	response *fhttp.Response,
	payload []byte,
	envelope apiEnvelope,
	expectedState string,
	transientState LifecycleState,
) (selectedResponse *fhttp.Response, selectedPayload []byte, selectedEnvelope apiEnvelope, authorizationCode string, errSelection error) {
	if loginMethod != LoginMethodPasswordTOTP || !isEmailOTPChallenge(envelope.PageType, envelope.ContinueURL) ||
		isMFAChallenge(envelope.PageType, envelope.ContinueURL) {
		return response, payload, envelope, "", nil
	}
	if authError := classifyPageType(envelope.PageType); authError != nil && authError.Code != "email_otp_required" {
		return response, payload, envelope, "", nil
	}
	defer func() {
		if authError, ok := AsAuthError(errSelection); ok && authError != nil && authError.FailureStage == "" {
			authError.FailureStage = "authorize_redirect"
		}
	}()

	referer := responseRequestURL(response)
	if referer != "" {
		if authError := validateOAuthContinuationOrigin(referer, service.options.AuthBaseURL); authError != nil {
			return response, payload, envelope, "", authError
		}
	}
	if strings.TrimSpace(envelope.ContinueURL) != "" {
		challengeURL := resolveURL(service.options.AuthBaseURL, envelope.ContinueURL)
		if authError := validateOAuthContinuationOrigin(challengeURL, service.options.AuthBaseURL); authError != nil {
			return response, payload, envelope, "", authError
		}
		referer = challengeURL
	}
	if strings.TrimSpace(referer) == "" {
		referer = service.options.AuthBaseURL + "/email-verification"
	}

	passwordURL := service.options.AuthBaseURL + "/log-in/password"
	selectedResponse, selectedPayload, errSelection = client.DoNoRedirect(
		ctx, http.MethodGet, passwordURL, authorizationNavigationHeaders(referer), nil,
	)
	if errSelection != nil {
		return response, payload, envelope, "", networkAuthError("authorize_redirect_network_error", transientState, errSelection)
	}
	selectedResponse, selectedPayload, authorizationCode, errSelection = service.followAuthorizationRedirects(
		ctx, client, selectedResponse, selectedPayload, expectedState, transientState,
	)
	if errSelection != nil || authorizationCode != "" {
		return selectedResponse, selectedPayload, apiEnvelope{}, authorizationCode, errSelection
	}
	if authError := classifyHTTPResponse("authorize_redirect", responseStatusCode(selectedResponse), selectedPayload, transientState); authError != nil {
		return selectedResponse, selectedPayload, apiEnvelope{}, "", authError
	}
	if authError := classifyPermanentAccountPayload(selectedPayload); authError != nil {
		return selectedResponse, selectedPayload, apiEnvelope{}, "", authError
	}
	selectedEnvelope = parseAuthorizationEnvelope(selectedResponse, selectedPayload)
	if selectedEnvelope.ContinueURL != "" {
		continueURL := resolveURL(service.options.AuthBaseURL, selectedEnvelope.ContinueURL)
		if code, matched, authError := parseOAuthCallback(continueURL, service.options.RedirectURL, expectedState); matched {
			if authError != nil {
				return selectedResponse, selectedPayload, selectedEnvelope, "", authError
			}
			return selectedResponse, selectedPayload, selectedEnvelope, code, nil
		}
		if authError := validateOAuthContinuationOrigin(continueURL, service.options.AuthBaseURL); authError != nil {
			return selectedResponse, selectedPayload, selectedEnvelope, "", authError
		}
	}
	if isMFAChallenge(selectedEnvelope.PageType, selectedEnvelope.ContinueURL) {
		return selectedResponse, selectedPayload, selectedEnvelope, "", nil
	}
	if selectedEnvelope.ContinueURL != "" {
		if authError := classifyOAuthContinuationURL(resolveURL(service.options.AuthBaseURL, selectedEnvelope.ContinueURL), service.options.AuthBaseURL); authError != nil {
			return selectedResponse, selectedPayload, selectedEnvelope, "", authError
		}
	}
	if authError := classifyPageType(selectedEnvelope.PageType); authError != nil {
		return selectedResponse, selectedPayload, selectedEnvelope, "", authError
	}
	selectedURL := responseRequestURL(selectedResponse)
	pageType := normalizeCode(selectedEnvelope.PageType)
	if (pageType != "" && pageType != "password" && pageType != "login_password") ||
		!isPasswordChallenge(pageType, firstNonEmptyString(selectedEnvelope.ContinueURL, selectedURL)) {
		return selectedResponse, selectedPayload, selectedEnvelope, "", authorizationCompletionError(
			"authorize_redirect", responseStatusCode(selectedResponse), "password selection did not reach a recognized password page",
		)
	}
	// The selected document is already open; avoid fetching its own continuation again.
	if resolveURL(service.options.AuthBaseURL, selectedEnvelope.ContinueURL) == selectedURL {
		selectedEnvelope.ContinueURL = ""
	}
	return selectedResponse, selectedPayload, selectedEnvelope, "", nil
}

func (service *Service) followAuthorizationRedirects(ctx context.Context, client *Client, response *fhttp.Response, payload []byte, expectedState string, transientState LifecycleState) (*fhttp.Response, []byte, string, error) {
	var replayBody []byte
	hasReplayBody := false
	for redirects := 0; response != nil && isChatGPTWebRedirectStatus(response.StatusCode); redirects++ {
		if redirects >= 10 {
			return response, payload, "", newAuthError("oauth_redirect_limit", transientState, response.StatusCode, true, false, "OAuth redirect limit exceeded", nil)
		}
		currentURL := responseRequestURL(response)
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			return response, payload, "", authorizationCompletionError("authorize_redirect", response.StatusCode, "authorization redirect did not provide a destination")
		}
		nextURL := resolveURL(currentURL, location)
		if code, matched, authError := parseOAuthCallback(nextURL, service.options.RedirectURL, expectedState); matched {
			if authError != nil {
				return response, payload, "", authError
			}
			return response, payload, code, nil
		}
		if authError := validateOAuthContinuationOrigin(nextURL, service.options.AuthBaseURL); authError != nil {
			return response, payload, "", authError
		}
		method := http.MethodGet
		headers := authorizationNavigationHeaders(currentURL)
		var body io.Reader
		if response.StatusCode == http.StatusTemporaryRedirect || response.StatusCode == http.StatusPermanentRedirect {
			request := response.Request
			if request != nil && request.Method != "" {
				method = request.Method
			}
			if method != http.MethodGet && method != http.MethodHead {
				if request != nil && request.GetBody != nil {
					replayReader, errBody := request.GetBody()
					if errBody != nil {
						return response, payload, "", newAuthError("oauth_redirect_body_unavailable", transientState, response.StatusCode, false, true, "authorization redirect could not safely replay its request body", errBody)
					}
					replayBody, errBody = io.ReadAll(replayReader)
					if errClose := replayReader.Close(); errBody == nil {
						errBody = errClose
					}
					if errBody != nil {
						return response, payload, "", newAuthError("oauth_redirect_body_unavailable", transientState, response.StatusCode, false, true, "authorization redirect could not safely replay its request body", errBody)
					}
					hasReplayBody = true
				} else if !hasReplayBody {
					return response, payload, "", newAuthError("oauth_redirect_body_unavailable", transientState, response.StatusCode, false, true, "authorization redirect could not safely replay its request body", nil)
				}
				body = bytes.NewReader(replayBody)
				headers = authorizationReplayHeaders(request.Header, currentURL)
			}
		}
		var err error
		response, payload, err = client.DoNoRedirect(ctx, method, nextURL, headers, body)
		if err != nil {
			return response, payload, "", networkAuthError("authorize_redirect_network_error", transientState, err)
		}
	}
	return response, payload, "", nil
}

func authorizationReplayHeaders(source fhttp.Header, referer string) map[string]string {
	headers := make(map[string]string, len(source)+1)
	for key, values := range source {
		normalized := strings.ToLower(strings.TrimSpace(key))
		if key == fhttp.HeaderOrderKey {
			continue
		}
		switch normalized {
		case "", "host", "cookie", "content-length", "transfer-encoding":
			continue
		}
		if len(values) > 0 {
			headers[key] = values[0]
		}
	}
	headers["referer"] = referer
	return headers
}

func (service *Service) followPasswordRedirects(
	ctx context.Context,
	client *Client,
	response *fhttp.Response,
	payload []byte,
	password, deviceID, sentinelToken, expectedState string,
	transientState LifecycleState,
) (*fhttp.Response, []byte, string, error) {
	method := http.MethodPost
	for redirects := 0; response != nil && isChatGPTWebRedirectStatus(response.StatusCode); redirects++ {
		if redirects >= 10 {
			return response, payload, "", newAuthError("oauth_redirect_limit", transientState, response.StatusCode, true, false, "OAuth redirect limit exceeded", nil)
		}
		currentURL := responseRequestURL(response)
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			return response, payload, "", authorizationCompletionError("password_verify", response.StatusCode, "password redirect did not provide a destination")
		}
		nextURL := resolveURL(currentURL, location)
		if code, matched, callbackError := parseOAuthCallback(nextURL, service.options.RedirectURL, expectedState); matched {
			if callbackError != nil {
				return response, payload, "", callbackError
			}
			return response, payload, code, nil
		}
		if authError := validateOAuthContinuationOrigin(nextURL, service.options.AuthBaseURL); authError != nil {
			return response, payload, "", authError
		}

		if response.StatusCode != http.StatusTemporaryRedirect && response.StatusCode != http.StatusPermanentRedirect {
			method = http.MethodGet
		}
		var err error
		if method == http.MethodPost {
			response, payload, err = client.DoJSON(ctx, false, http.MethodPost, nextURL,
				service.apiHeaders(deviceID, currentURL, sentinelToken),
				map[string]string{"password": password})
		} else {
			response, payload, err = client.DoNoRedirect(ctx, http.MethodGet, nextURL,
				authorizationNavigationHeaders(currentURL), nil)
		}
		if err != nil {
			return response, payload, "", networkAuthError("oauth_redirect_network_error", transientState, err)
		}
	}
	return response, payload, "", nil
}

func (service *Service) authorizeURL(email, deviceID, state, nonce, challenge string) string {
	parameters := url.Values{
		"issuer":                {service.options.AuthBaseURL},
		"client_id":             {service.options.ClientID},
		"audience":              {service.options.Audience},
		"redirect_uri":          {service.options.RedirectURL},
		"device_id":             {deviceID},
		"screen_hint":           {"login_or_signup"},
		"max_age":               {"0"},
		"login_hint":            {email},
		"scope":                 {"openid profile email offline_access"},
		"response_type":         {"code"},
		"response_mode":         {"query"},
		"state":                 {state},
		"nonce":                 {nonce},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
		"auth0Client":           {auth0Client},
	}
	return service.options.AuthBaseURL + "/api/accounts/authorize?" + parameters.Encode()
}

func (service *Service) apiHeaders(deviceID, referer, sentinelToken string) map[string]string {
	return map[string]string{
		"accept":                "application/json",
		"content-type":          "application/json",
		"oai-device-id":         deviceID,
		"openai-sentinel-token": sentinelToken,
		"origin":                service.options.AuthBaseURL,
		"referer":               referer,
		"sec-fetch-dest":        "empty",
		"sec-fetch-mode":        "cors",
		"sec-fetch-site":        "same-origin",
	}
}

func (service *Service) oauthValues() (PKCE, string, string, error) {
	pkce, err := GeneratePKCE(service.options.Rand)
	if err != nil {
		return PKCE{}, "", "", err
	}
	state, err := GenerateState(service.options.Rand)
	if err != nil {
		return PKCE{}, "", "", err
	}
	nonce, err := GenerateNonce(service.options.Rand)
	if err != nil {
		return PKCE{}, "", "", err
	}
	return pkce, state, nonce, nil
}

func (service *Service) acquisitionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return service.acquisitionContextWithTimeout(ctx, service.options.AcquisitionTimeout)
}

func (service *Service) acquisitionContextWithTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}
