package chatgptweb

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
	log "github.com/sirupsen/logrus"
)

type Service struct {
	options Options
}

type LoginService = Service

func NewService(options Options) *Service {
	if strings.TrimSpace(options.AuthBaseURL) == "" {
		options.AuthBaseURL = AuthBaseURL
	}
	if strings.TrimSpace(options.SessionBaseURL) == "" {
		options.SessionBaseURL = SessionBaseURL
	}
	if strings.TrimSpace(options.SentinelBaseURL) == "" {
		options.SentinelBaseURL = defaultSentinelBaseURL
	}
	if strings.TrimSpace(options.RedirectURL) == "" {
		options.RedirectURL = RedirectURL
	}
	if strings.TrimSpace(options.ClientID) == "" {
		options.ClientID = OAuthClientID
	}
	if strings.TrimSpace(options.Audience) == "" {
		options.Audience = AudienceURL
	}
	if options.AcquisitionTimeout == 0 {
		options.AcquisitionTimeout = DefaultAcquisitionTimeout
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.API798HTTPClient == nil {
		options.API798HTTPClient = newAPI798HTTPClient()
	}
	if options.API798AcquisitionTimeout < DefaultAPI798AcquisitionTimeout {
		options.API798AcquisitionTimeout = DefaultAPI798AcquisitionTimeout
	}
	if options.API798RequestTimeout <= 0 {
		options.API798RequestTimeout = 15 * time.Second
	}
	if options.API798PollInterval <= 0 {
		options.API798PollInterval = 2 * time.Second
	}
	if options.API798UndatedDelay <= 0 {
		options.API798UndatedDelay = 30 * time.Second
	}
	options.Rand = randomReader(options.Rand)
	options.Persona = browserprofile.NormalizePersona(options.Persona)
	options.AuthBaseURL = strings.TrimRight(strings.TrimSpace(options.AuthBaseURL), "/")
	options.SessionBaseURL = strings.TrimRight(strings.TrimSpace(options.SessionBaseURL), "/")
	options.SentinelBaseURL = strings.TrimRight(strings.TrimSpace(options.SentinelBaseURL), "/")
	return &Service{options: options}
}

func NewLoginService(options Options) *LoginService {
	return NewService(options)
}

func (service *Service) Login(ctx context.Context, input LoginInput) (*Credential, error) {
	ctx = withBrowserRegionFlow(ctx)
	loginProxy := input.LoginProxy
	flowAttempts := 1
	acquisitionTimeout := service.LoginAcquisitionTimeout(input)
	if loginProxy.Enabled {
		flowAttempts = max(1, loginProxy.FlowAttempts)
	}
	selector, errSelector := newLoginProxySelector(loginProxy, service.options.Rand)
	if errSelector != nil {
		credential := service.loginCredential(input)
		pendingState := LifecycleLoginPending
		if input.Relogin {
			pendingState = LifecycleReloginPending
		}
		authError := newAuthError(
			"login_proxy_invalid",
			pendingState,
			0,
			false,
			true,
			"login proxy configuration is invalid",
			errSelector,
		)
		authError.FailureStage = "client_initialization"
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}

	acquisitionContext, cancel := service.acquisitionContextWithTimeout(ctx, acquisitionTimeout)
	defer cancel()
	var (
		credential *Credential
		errLogin   error
	)
	for flowAttempt := 1; flowAttempt <= flowAttempts; flowAttempt++ {
		credential, errLogin = service.loginOnce(acquisitionContext, input, selector, acquisitionTimeout)
		if errLogin == nil {
			return credential, nil
		}
		if credential != nil {
			input.Credential = credential
		}
		authError := ensureAuthError(errLogin, LifecycleLoginPending)
		authError.Attempts = flowAttempt
		if authError.FailureStage == "" {
			authError.FailureStage = loginFailureStage(authError.Code)
		}
		errLogin = authError
		retryFreshFlow := authError.Retryable || shouldRetryInvalidPasskeyResponse(input, authError)
		if !retryFreshFlow || flowAttempt >= flowAttempts {
			return credential, errLogin
		}
		log.WithFields(log.Fields{
			"stage":        authError.FailureStage,
			"flow_attempt": flowAttempt,
			"flow_total":   flowAttempts,
		}).Warn("chatgpt web login flow failed; starting a fresh flow")
		if errDelay := waitLoginRetry(acquisitionContext, loginProxy.RetryDelay, flowAttempt); errDelay != nil {
			timeoutError := networkAuthError("authentication_network_error", authError.State, errDelay)
			timeoutError.Attempts = flowAttempt
			timeoutError.FailureStage = authError.FailureStage
			service.applyFailure(credential, timeoutError, input.Relogin)
			return credential, timeoutError
		}
	}
	return credential, errLogin
}

// LoginAcquisitionTimeout returns the complete-flow timeout required by input.
func (service *Service) LoginAcquisitionTimeout(input LoginInput) time.Duration {
	timeout := service.options.AcquisitionTimeout
	if input.LoginProxy.Enabled && input.LoginProxy.AcquisitionTimeout > 0 {
		timeout = input.LoginProxy.AcquisitionTimeout
	}
	credential := service.loginCredential(input)
	method, errResolve := ResolveLoginMethod(credential, input.AllowAutoAPI798)
	if errResolve == nil && method == LoginMethodAPI798 && timeout < service.options.API798AcquisitionTimeout {
		timeout = service.options.API798AcquisitionTimeout
	}
	return timeout
}

func shouldRetryInvalidPasskeyResponse(input LoginInput, authError *AuthError) bool {
	return input.RetryInvalidPasskeyResponse && authError != nil &&
		authError.StatusCode == http.StatusBadRequest && authError.Terminal && !authError.Retryable &&
		authError.FailureStage == "passkey_verify" && authError.DiagnosticCode == "invalid_passkey_response"
}

func (service *Service) loginOnce(acquisitionContext context.Context, input LoginInput, selector *loginProxySelector, acquisitionTimeout time.Duration) (*Credential, error) {
	credential := service.loginCredential(input)
	pendingState := LifecycleLoginPending
	if input.Relogin {
		pendingState = LifecycleReloginPending
	}
	service.updateLifecycle(credential, pendingState, "")
	if credential.Email == "" {
		authError := newAuthError("missing_credentials", LifecycleReauthRequired, 0, false, true, "email is required", nil)
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}
	loginMethod, errResolve := ResolveLoginMethod(credential, input.AllowAutoAPI798)
	if errResolve != nil {
		resolutionError, _ := errResolve.(*LoginMethodResolutionError)
		code := "missing_credentials"
		message := "chatgpt web login method is unavailable"
		if resolutionError != nil {
			code = resolutionError.Code
			message = resolutionError.Message
		}
		authError := newAuthError(code, LifecycleReauthRequired, 0, false, true, message, errResolve)
		authError.FailureStage = "login_method"
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}
	if err := EnsureCredentialRuntimeIDsForURL(credential, service.options.Rand, service.options.AuthBaseURL); err != nil {
		authError := newAuthError("random_generation_failed", pendingState, 0, false, true, "initialize browser identity", err)
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}

	var (
		client *Client
		err    error
	)
	loginCookies := credential.Cookies
	if loginMethod == LoginMethodAdvancedSecurityPasskey {
		// An AAS possession challenge belongs to the newly-created OAuth login
		// session. Reusing persisted ChatGPT or auth.openai.com cookies can bind
		// issue_method_challenge and verify to different/expired sessions, which
		// the upstream reports as login_challenge_not_found_in_session or
		// "Session ... Please start over". Start with an isolated jar and add the
		// stable oai-did below, matching the enrollment validation flow.
		loginCookies = nil
	}
	if selector != nil {
		client, err = newLoginClient(credential.Persona, loginCookies, selector, acquisitionTimeout, TLSOptionsFromContext(acquisitionContext))
	} else {
		client, err = NewAcquisitionClient(credential.Persona, input.ProxyURL, loginCookies, acquisitionTimeout, TLSOptionsFromContext(acquisitionContext))
		if err == nil {
			client.loginRetry = &loginClientRetry{attempts: 1}
		}
	}
	if err != nil {
		authError := newAuthError("client_initialization_failed", pendingState, 0, true, false, "initialize browser client", err)
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}
	defer client.CloseIdleConnections()
	defer client.CloseActiveAcquisitionConnections()
	if err := service.prepareBrowserRegionClient(acquisitionContext, client); err != nil {
		return credential, err
	}

	deviceID := strings.TrimSpace(credential.DeviceID)
	if err := client.SetCookie(service.options.AuthBaseURL, "oai-did", deviceID); err != nil {
		authError := newAuthError("cookie_initialization_failed", pendingState, 0, false, true, "initialize device cookie", err)
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}
	if loginMethod == LoginMethodPasskey || loginMethod == LoginMethodAdvancedSecurityPasskey {
		if err := client.SetCookie(service.options.SessionBaseURL, "oai-did", deviceID); err != nil {
			authError := newAuthError("cookie_initialization_failed", pendingState, 0, false, true, "initialize Passkey device cookie", err)
			service.applyFailure(credential, authError, input.Relogin)
			return credential, authError
		}
		if loginMethod == LoginMethodAdvancedSecurityPasskey {
			return service.loginWithAdvancedSecurityPasskey(acquisitionContext, client, credential, input, pendingState)
		}
		return service.loginWithPasskey(acquisitionContext, client, credential, input, pendingState)
	}

	var api798Session *api798MailboxSession
	if loginMethod == LoginMethodAPI798 {
		var authError *AuthError
		api798Session, authError = service.newAPI798MailboxSession(credential)
		if authError != nil {
			return service.loginFailure(credential, input.Relogin, authError)
		}
		if authError = api798Session.prepare(acquisitionContext); authError != nil {
			return service.loginFailure(credential, input.Relogin, authError)
		}
	}

	pkce, state, nonce, err := service.oauthValues()
	if err != nil {
		authError := newAuthError("random_generation_failed", pendingState, 0, false, true, "initialize OAuth request", err)
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}
	sentinel, err := NewSentinelWithEnvironment(
		client,
		service.options.SentinelBaseURL,
		service.options.AuthBaseURL,
		deviceID,
		ResolveCredentialBrowserEnvironment(credential, ""),
		service.options.Rand,
		service.options.Now,
	)
	if err != nil {
		authError := newAuthError("sentinel_initialization_failed", pendingState, 0, false, true, "initialize sentinel", err)
		service.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}

	attempt := &loginAuthorization{
		client: client, credential: credential, pending: pendingState, method: loginMethod,
		mailbox: api798Session, deviceID: deviceID, state: state, pkce: pkce, sentinel: sentinel, relogin: input.Relogin,
	}
	return service.authorizeLogin(acquisitionContext, attempt, nonce, input)
}

// loginAuthorization belongs to a single attempt. loginOnce owns the client's lifetime.
type loginAuthorization struct {
	client          *Client
	credential      *Credential
	pending         LifecycleState
	method          LoginMethod
	mailbox         *api798MailboxSession
	deviceID, state string
	pkce            PKCE
	sentinel        loginHeaders
	relogin         bool
}

// Check callbacks on both the response and the continuation before
// allowing a subsequent navigation. All callbacks share the same state.
func (service *Service) authorizationRedirect(attempt *loginAuthorization, requestURL string, envelope apiEnvelope) (string, bool, *AuthError) {
	if requestURL != "" {
		if code, matched, err := parseOAuthCallback(requestURL, service.options.RedirectURL, attempt.state); matched {
			return code, true, err
		}
	}
	if envelope.ContinueURL == "" {
		return "", false, nil
	}
	continueURL := resolveURL(service.options.AuthBaseURL, envelope.ContinueURL)
	if code, matched, err := parseOAuthCallback(continueURL, service.options.RedirectURL, attempt.state); matched {
		return code, true, err
	}
	if !isMFAChallenge(envelope.PageType, envelope.ContinueURL) &&
		!(attempt.method == LoginMethodAPI798 && isEmailOTPChallenge(envelope.PageType, envelope.ContinueURL)) {
		if authError := classifyOAuthContinuationURL(continueURL, service.options.AuthBaseURL); authError != nil {
			authError.FailureStage = "authorize"
			return "", false, authError
		}
	}
	return "", false, nil
}

func (service *Service) authorizeLogin(acquisitionContext context.Context, attempt *loginAuthorization, nonce string, input LoginInput) (*Credential, error) {
	client, credential, pendingState := attempt.client, attempt.credential, attempt.pending
	loginMethod, api798Session, deviceID := attempt.method, attempt.mailbox, attempt.deviceID
	state, pkce, sentinel := attempt.state, attempt.pkce, attempt.sentinel
	completeAPI798FromEnvelope := func(envelope apiEnvelope, referer string, issuedAt time.Time) (*Credential, error, bool) {
		if loginMethod != LoginMethodAPI798 {
			return nil, nil, false
		}
		readyAt, ready, authError := service.ensureAPI798EmailOTPChallenge(
			acquisitionContext, client, api798Session, envelope, referer, issuedAt, pendingState,
		)
		if authError != nil {
			result, errFailure := service.loginFailure(credential, input.Relogin, authError)
			return result, errFailure, true
		}
		if !ready {
			return nil, nil, false
		}
		result, errComplete := service.completeAPI798EmailOTP(
			acquisitionContext, client, sentinel, input.BeginSentinelObserver, credential, input.Relogin, pendingState,
			api798Session, readyAt, deviceID, state, pkce.CodeVerifier,
		)
		return result, errComplete, true
	}

	authorizeURL := service.authorizeURL(credential.Email, deviceID, state, nonce, pkce.CodeChallenge)
	api798IssuedAt := service.options.Now().Add(-api798MailClockSkew)
	response, payload, err := client.DoFollowOnce(acquisitionContext, http.MethodGet, authorizeURL, map[string]string{
		"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
		"referer":                   redirectOrigin(service.options.RedirectURL) + "/",
		"sec-fetch-dest":            "document",
		"sec-fetch-mode":            "navigate",
		"sec-fetch-site":            "cross-site",
		"sec-fetch-user":            "?1",
		"upgrade-insecure-requests": "1",
	}, nil)
	if err != nil {
		return service.loginFailure(credential, input.Relogin, networkAuthError("authorize_network_error", pendingState, err))
	}
	if authError := classifyHTTPResponse("authorize", response.StatusCode, payload, pendingState); authError != nil {
		return service.loginFailure(credential, input.Relogin, authError)
	}
	authorizeEnvelope := parseAuthorizationEnvelope(response, payload)
	authorizeRequestURL := responseRequestURL(response)
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return service.loginFailure(credential, input.Relogin, authError)
	}
	if result, errComplete, handled := completeAPI798FromEnvelope(authorizeEnvelope, authorizeRequestURL, api798IssuedAt); handled {
		return result, errComplete
	}
	response, payload, authorizeEnvelope, passwordAuthorizationCode, err := service.selectPasswordLoginPage(
		acquisitionContext, client, loginMethod, response, payload, authorizeEnvelope, state, pendingState,
	)
	if err != nil {
		return service.loginFailure(credential, input.Relogin, ensureAuthError(err, pendingState))
	}
	if passwordAuthorizationCode != "" {
		return service.finishLogin(acquisitionContext, client, credential, input.Relogin, passwordAuthorizationCode, pkce.CodeVerifier)
	}
	authorizeRequestURL = responseRequestURL(response)
	if authError := classifyPageType(authorizeEnvelope.PageType); authError != nil && !isMFAChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) {
		if loginMethod == LoginMethodAPI798 && authError.Code == "passkey_required" {
			authError = api798AuthError("api798_email_otp_unavailable", response.StatusCode, false, true, "authorize", nil)
		}
		return service.loginFailure(credential, input.Relogin, authError)
	}
	if code, matched, errRedirect := service.authorizationRedirect(attempt, authorizeRequestURL, authorizeEnvelope); errRedirect != nil {
		return service.loginFailure(credential, input.Relogin, errRedirect)
	} else if matched {
		return service.finishLogin(acquisitionContext, client, credential, input.Relogin, code, pkce.CodeVerifier)
	}
	continueAuthorization, navigationError := classifyAuthorizeNavigation(authorizeRequestURL)
	if navigationError != nil && (isPasswordChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) ||
		isMFAChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) ||
		loginMethod == LoginMethodAPI798 && isEmailOTPChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL)) {
		navigationError = nil
	}
	if navigationError != nil {
		return service.loginFailure(credential, input.Relogin, navigationError)
	}
	if continueAuthorization {
		authorizeSentinel, err := sentinel.Token(acquisitionContext, "authorize_continue")
		if err != nil {
			return service.loginFailure(credential, input.Relogin, ensureAuthError(err, pendingState))
		}
		response, payload, err = client.DoJSON(acquisitionContext, false, http.MethodPost,
			service.options.AuthBaseURL+"/api/accounts/authorize/continue",
			service.apiHeaders(deviceID, service.options.AuthBaseURL+"/sign-in", authorizeSentinel),
			map[string]any{
				"username":    map[string]string{"value": credential.Email, "kind": "email"},
				"screen_hint": "login",
			})
		if err != nil {
			return service.loginFailure(credential, input.Relogin, networkAuthError("authorize_continue_network_error", pendingState, err))
		}
		response, payload, authorizationCode, redirectError := service.followAuthorizationRedirects(
			acquisitionContext, client, response, payload, state, pendingState,
		)
		if redirectError != nil {
			return service.loginFailure(credential, input.Relogin, ensureAuthError(redirectError, pendingState))
		}
		if authorizationCode != "" {
			return service.finishLogin(acquisitionContext, client, credential, input.Relogin, authorizationCode, pkce.CodeVerifier)
		}
		if authError := classifyHTTPResponse("authorize_continue", response.StatusCode, payload, pendingState); authError != nil {
			return service.loginFailure(credential, input.Relogin, authError)
		}
		if authError := classifyPermanentAccountPayload(payload); authError != nil {
			return service.loginFailure(credential, input.Relogin, authError)
		}
		if code, matched, callbackError := parseOAuthCallback(responseRequestURL(response), service.options.RedirectURL, state); matched {
			if callbackError != nil {
				return service.loginFailure(credential, input.Relogin, callbackError)
			}
			return service.finishLogin(acquisitionContext, client, credential, input.Relogin, code, pkce.CodeVerifier)
		}
		authorizeEnvelope = parseAuthorizationEnvelope(response, payload)
		if result, errComplete, handled := completeAPI798FromEnvelope(authorizeEnvelope, responseRequestURL(response), api798IssuedAt); handled {
			return result, errComplete
		}
		response, payload, authorizeEnvelope, passwordAuthorizationCode, err = service.selectPasswordLoginPage(
			acquisitionContext, client, loginMethod, response, payload, authorizeEnvelope, state, pendingState,
		)
		if err != nil {
			return service.loginFailure(credential, input.Relogin, ensureAuthError(err, pendingState))
		}
		if passwordAuthorizationCode != "" {
			return service.finishLogin(acquisitionContext, client, credential, input.Relogin, passwordAuthorizationCode, pkce.CodeVerifier)
		}
		if !isMFAChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) {
			if authError := classifyPageType(authorizeEnvelope.PageType); authError != nil {
				if loginMethod == LoginMethodAPI798 && authError.Code == "passkey_required" {
					authError = api798AuthError("api798_email_otp_unavailable", response.StatusCode, false, true, "authorize", nil)
				}
				return service.loginFailure(credential, input.Relogin, authError)
			}
			if authorizeEnvelope.ContinueURL != "" {
				response, followPayload, authorizationCode, followError := service.openAuthorizationPage(
					acquisitionContext, client, authorizeEnvelope.ContinueURL, state, pendingState,
				)
				if followError != nil {
					return service.loginFailure(credential, input.Relogin, ensureAuthError(followError, pendingState))
				}
				if authorizationCode != "" {
					return service.finishLogin(acquisitionContext, client, credential, input.Relogin, authorizationCode, pkce.CodeVerifier)
				}
				if authError := classifyHTTPResponse("authorize_redirect", response.StatusCode, followPayload, pendingState); authError != nil {
					return service.loginFailure(credential, input.Relogin, authError)
				}
				if authError := classifyPermanentAccountPayload(followPayload); authError != nil {
					return service.loginFailure(credential, input.Relogin, authError)
				}
				authorizeEnvelope = parseAuthorizationEnvelope(response, followPayload)
				if result, errComplete, handled := completeAPI798FromEnvelope(authorizeEnvelope, responseRequestURL(response), api798IssuedAt); handled {
					return result, errComplete
				}
				response, followPayload, authorizeEnvelope, passwordAuthorizationCode, err = service.selectPasswordLoginPage(
					acquisitionContext, client, loginMethod, response, followPayload, authorizeEnvelope, state, pendingState,
				)
				if err != nil {
					return service.loginFailure(credential, input.Relogin, ensureAuthError(err, pendingState))
				}
				if passwordAuthorizationCode != "" {
					return service.finishLogin(acquisitionContext, client, credential, input.Relogin, passwordAuthorizationCode, pkce.CodeVerifier)
				}
				if authError := classifyPageType(authorizeEnvelope.PageType); authError != nil && !isMFAChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) {
					if loginMethod == LoginMethodAPI798 && authError.Code == "passkey_required" {
						authError = api798AuthError("api798_email_otp_unavailable", response.StatusCode, false, true, "authorize", nil)
					}
					return service.loginFailure(credential, input.Relogin, authError)
				}
				if code, matched, callbackError := parseOAuthCallback(responseRequestURL(response), service.options.RedirectURL, state); matched {
					if callbackError != nil {
						return service.loginFailure(credential, input.Relogin, callbackError)
					}
					return service.finishLogin(acquisitionContext, client, credential, input.Relogin, code, pkce.CodeVerifier)
				}
			}
		}
	}

	return service.completeLoginChallenge(acquisitionContext, attempt, authorizeEnvelope, response.StatusCode)
}

func (service *Service) completeLoginChallenge(acquisitionContext context.Context, attempt *loginAuthorization, authorizeEnvelope apiEnvelope, statusCode int) (*Credential, error) {
	client, credential, pendingState := attempt.client, attempt.credential, attempt.pending
	loginMethod, api798Session, deviceID := attempt.method, attempt.mailbox, attempt.deviceID
	state, pkce := attempt.state, attempt.pkce
	var err error
	if isMFAChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) {
		if loginMethod == LoginMethodAPI798 {
			authorizeEnvelope, err = service.verifyAPI798MFAEmailChallenge(
				acquisitionContext, client, api798Session, deviceID, authorizeEnvelope, pendingState,
			)
		} else {
			authorizeEnvelope, err = service.verifyTOTPChallenge(acquisitionContext, client, credential, deviceID, authorizeEnvelope)
		}
		if err != nil {
			return service.loginFailure(credential, attempt.relogin, ensureAuthError(err, pendingState))
		}
		if authorizeEnvelope.ContinueURL == "" {
			authError := authorizationCompletionError("mfa_verify", statusCode, "MFA verification did not return an OAuth continuation")
			return service.loginFailure(credential, attempt.relogin, authError)
		}
		code, followError := service.followOAuthCode(acquisitionContext, client, authorizeEnvelope.ContinueURL, state, pendingState)
		if followError != nil {
			return service.loginFailure(credential, attempt.relogin, ensureAuthError(followError, pendingState))
		}
		return service.finishLogin(acquisitionContext, client, credential, attempt.relogin, code, pkce.CodeVerifier)
	}
	if loginMethod == LoginMethodAPI798 {
		authError := api798AuthError("api798_email_otp_unavailable", statusCode, false, true, "authorize", nil)
		return service.loginFailure(credential, attempt.relogin, authError)
	}
	return service.verifyLoginPassword(acquisitionContext, attempt)
}

func (service *Service) verifyLoginPassword(acquisitionContext context.Context, attempt *loginAuthorization) (*Credential, error) {
	client, credential, pendingState := attempt.client, attempt.credential, attempt.pending
	state, pkce, sentinel, deviceID := attempt.state, attempt.pkce, attempt.sentinel, attempt.deviceID
	passwordSentinel, err := sentinel.Token(acquisitionContext, "password_verify")
	if err != nil {
		return service.loginFailure(credential, attempt.relogin, ensureAuthError(err, pendingState))
	}
	response, payload, err := client.DoJSON(acquisitionContext, false, http.MethodPost,
		service.options.AuthBaseURL+"/api/accounts/password/verify",
		service.apiHeaders(deviceID, service.options.AuthBaseURL+"/log-in/password", passwordSentinel),
		map[string]string{"password": credential.Password})
	if err != nil {
		return service.loginFailure(credential, attempt.relogin, networkAuthError("password_verify_network_error", pendingState, err))
	}
	var redirectCode string
	response, payload, redirectCode, err = service.followPasswordRedirects(
		acquisitionContext,
		client,
		response,
		payload,
		credential.Password,
		deviceID,
		passwordSentinel,
		state,
		pendingState,
	)
	if err != nil {
		return service.loginFailure(credential, attempt.relogin, ensureAuthError(err, pendingState))
	}
	if redirectCode != "" {
		return service.finishLogin(acquisitionContext, client, credential, attempt.relogin, redirectCode, pkce.CodeVerifier)
	}
	if authError := classifyHTTPResponse("password_verify", response.StatusCode, payload, pendingState); authError != nil {
		return service.loginFailure(credential, attempt.relogin, authError)
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return service.loginFailure(credential, attempt.relogin, authError)
	}
	passwordEnvelope := parseAuthorizationEnvelope(response, payload)
	if isMFAChallenge(passwordEnvelope.PageType, passwordEnvelope.ContinueURL) {
		passwordEnvelope, err = service.verifyTOTPChallenge(acquisitionContext, client, credential, deviceID, passwordEnvelope)
		if err != nil {
			return service.loginFailure(credential, attempt.relogin, ensureAuthError(err, pendingState))
		}
	} else if authError := classifyPageType(passwordEnvelope.PageType); authError != nil {
		authError.FailureStage = "password_verify"
		return service.loginFailure(credential, attempt.relogin, authError)
	}
	if passwordEnvelope.ContinueURL == "" {
		authError := authorizationCompletionError("password_verify", response.StatusCode, "password verification did not return an OAuth continuation")
		return service.loginFailure(credential, attempt.relogin, authError)
	}

	code, err := service.followOAuthCode(acquisitionContext, client, passwordEnvelope.ContinueURL, state, pendingState)
	if err != nil {
		return service.loginFailure(credential, attempt.relogin, ensureAuthError(err, pendingState))
	}
	return service.finishLogin(acquisitionContext, client, credential, attempt.relogin, code, pkce.CodeVerifier)
}
