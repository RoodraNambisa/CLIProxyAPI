package chatgptweb

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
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
	options.Persona = normalizePersona(options.Persona)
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
	sentinel        *Sentinel
	relogin         bool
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
	if authorizeRequestURL != "" {
		if code, matched, callbackError := parseOAuthCallback(authorizeRequestURL, service.options.RedirectURL, state); matched {
			if callbackError != nil {
				return service.loginFailure(credential, input.Relogin, callbackError)
			}
			return service.finishLogin(acquisitionContext, client, credential, input.Relogin, code, pkce.CodeVerifier)
		}
	}
	if authorizeEnvelope.ContinueURL != "" {
		continueURL := resolveURL(service.options.AuthBaseURL, authorizeEnvelope.ContinueURL)
		if code, matched, callbackError := parseOAuthCallback(continueURL, service.options.RedirectURL, state); matched {
			if callbackError != nil {
				return service.loginFailure(credential, input.Relogin, callbackError)
			}
			return service.finishLogin(acquisitionContext, client, credential, input.Relogin, code, pkce.CodeVerifier)
		}
		if !isMFAChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) &&
			!(loginMethod == LoginMethodAPI798 && isEmailOTPChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL)) {
			if authError := classifyOAuthContinuationURL(continueURL, service.options.AuthBaseURL); authError != nil {
				authError.FailureStage = "authorize"
				return service.loginFailure(credential, input.Relogin, authError)
			}
		}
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

func (service *Service) Refresh(ctx context.Context, credential Credential, proxyURL string) (*Credential, error) {
	refreshed := cloneCredential(&credential)
	refreshed.Type = Provider
	refreshed.Persona = normalizePersona(refreshed.Persona)
	if strings.TrimSpace(refreshed.RefreshToken) == "" {
		authError := newAuthError("refresh_token_missing", LifecycleReauthRequired, 0, false, true, "refresh token is required", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	service.updateLifecycle(refreshed, LifecycleRefreshing, "")
	if err := EnsureCredentialRuntimeIDsForURL(refreshed, service.options.Rand, service.options.AuthBaseURL); err != nil {
		authError := newAuthError("random_generation_failed", LifecycleActive, 0, false, true, "initialize browser identity", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	acquisitionContext, cancel := service.acquisitionContext(ctx)
	defer cancel()
	client, err := NewAcquisitionClient(refreshed.Persona, proxyURL, refreshed.Cookies, service.options.AcquisitionTimeout, TLSOptionsFromContext(ctx))
	if err != nil {
		authError := newAuthError("client_initialization_failed", LifecycleActive, 0, true, false, "initialize browser client", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	defer client.CloseIdleConnections()
	defer client.CloseActiveAcquisitionConnections()
	if err := client.SetCookie(service.options.AuthBaseURL, "oai-did", refreshed.DeviceID); err != nil {
		authError := newAuthError("cookie_initialization_failed", LifecycleActive, 0, false, true, "initialize device cookie", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	if err := service.prepareBrowserRegionClient(acquisitionContext, client); err != nil {
		return refreshed, err
	}
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshed.RefreshToken},
		"client_id":     {service.options.ClientID},
	}
	response, payload, err := client.DoNoRedirect(acquisitionContext, http.MethodPost,
		service.options.AuthBaseURL+"/oauth/token",
		map[string]string{
			"accept":       "application/json",
			"content-type": "application/x-www-form-urlencoded",
		}, strings.NewReader(form.Encode()))
	if err != nil {
		authError := networkAuthError("token_refresh_network_error", LifecycleActive, err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", LifecycleActive, response.StatusCode, true, false, "Cloudflare challenge blocked token refresh", nil)
		authError.FailureStage = "token_refresh"
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	if authError := classifyHTTPResponse("token_refresh", response.StatusCode, payload, LifecycleActive); authError != nil {
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	var tokenResponse tokenPayload
	if err := json.Unmarshal(payload, &tokenResponse); err != nil {
		authError := newAuthError("token_response_invalid", LifecycleActive, response.StatusCode, true, false, "refresh endpoint returned invalid JSON", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	if strings.TrimSpace(tokenResponse.AccessToken) == "" {
		authError := newAuthError("access_token_missing", LifecycleReauthRequired, response.StatusCode, false, true, "refresh endpoint did not return an access token", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	incomingIdentity := &Credential{
		AccessToken: strings.TrimSpace(tokenResponse.AccessToken),
		IDToken:     strings.TrimSpace(tokenResponse.IDToken),
	}
	PopulateCredentialIdentity(incomingIdentity)
	if credentialIdentityConflicts(&credential, incomingIdentity) {
		authError := newAuthError("identity_conflict", LifecycleReauthRequired, http.StatusConflict, false, true, "refreshed credential belongs to a different account", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	refreshed.AccessToken = strings.TrimSpace(tokenResponse.AccessToken)
	if strings.TrimSpace(tokenResponse.RefreshToken) != "" {
		refreshed.RefreshToken = strings.TrimSpace(tokenResponse.RefreshToken)
	}
	if strings.TrimSpace(tokenResponse.IDToken) != "" {
		refreshed.IDToken = strings.TrimSpace(tokenResponse.IDToken)
	}
	refreshed.Expired = tokenExpiryString(refreshed.AccessToken, refreshed.IDToken)
	PopulateCredentialIdentity(refreshed)
	refreshed.Cookies = client.ExportCookies()
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	refreshed.LastRefreshAt = service.timestamp()
	service.updateLifecycle(refreshed, LifecycleActive, "")
	return refreshed, nil
}

// RefreshSession exchanges a persisted ChatGPT session cookie for a current
// access token without changing the browser identity or proxy.
func (service *Service) RefreshSession(ctx context.Context, credential Credential, proxyURL string) (*Credential, error) {
	refreshed := cloneCredential(&credential)
	refreshed.Type = Provider
	refreshed.RefreshStrategy = RefreshStrategyChatGPTSession
	refreshed.CredentialMode = CredentialModeNative
	refreshed.Persona = normalizePersona(refreshed.Persona)
	refreshed.Cookies = scopeUnscopedCookiesForURL(refreshed.Cookies, service.options.SessionBaseURL)
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	if !HasSessionCookieForURL(refreshed.Cookies, service.options.SessionBaseURL) {
		authError := newAuthError("session_cookie_missing", LifecycleReauthRequired, 0, false, true, "chatgpt session cookie is required", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	service.updateLifecycle(refreshed, LifecycleRefreshing, "")
	if err := EnsureCredentialRuntimeIDsForURL(refreshed, service.options.Rand, service.options.SessionBaseURL); err != nil {
		authError := newAuthError("random_generation_failed", LifecycleActive, 0, false, true, "initialize browser identity", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	acquisitionContext, cancel := service.acquisitionContext(ctx)
	defer cancel()
	client, err := NewAcquisitionClient(refreshed.Persona, proxyURL, refreshed.Cookies, service.options.AcquisitionTimeout, TLSOptionsFromContext(ctx))
	if err != nil {
		authError := newAuthError("client_initialization_failed", LifecycleActive, 0, true, false, "initialize browser client", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	defer client.CloseIdleConnections()
	defer client.CloseActiveAcquisitionConnections()
	if err := service.prepareBrowserRegionClient(acquisitionContext, client); err != nil {
		return refreshed, err
	}
	if err = client.SetCookie(service.options.SessionBaseURL, "oai-did", refreshed.DeviceID); err != nil {
		authError := newAuthError("cookie_initialization_failed", LifecycleActive, 0, false, true, "initialize device cookie", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	session, authError := service.refreshSessionToken(acquisitionContext, client)
	incomingIdentity := &Credential{
		Email:       strings.TrimSpace(session.User.Email),
		AccountID:   strings.TrimSpace(session.Account.ID),
		UserID:      strings.TrimSpace(session.User.ID),
		AccessToken: strings.TrimSpace(session.AccessToken),
	}
	PopulateCredentialIdentity(incomingIdentity)
	if credentialIdentityConflicts(&credential, incomingIdentity) {
		authError := newAuthError("identity_conflict", LifecycleReauthRequired, http.StatusConflict, false, true, "chatgpt session belongs to a different account", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	refreshed.Cookies = client.ExportCookies()
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	if authError != nil {
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	refreshed.AccessToken = strings.TrimSpace(session.AccessToken)
	refreshed.Expired = tokenExpiryString(refreshed.AccessToken)
	if email := strings.TrimSpace(session.User.Email); email != "" {
		refreshed.Email = email
	}
	if accountID := strings.TrimSpace(session.Account.ID); accountID != "" {
		refreshed.AccountID = accountID
	}
	if userID := strings.TrimSpace(session.User.ID); userID != "" {
		refreshed.UserID = userID
	}
	if planType := strings.TrimSpace(session.Account.PlanType); planType != "" {
		refreshed.PlanType = planType
	}
	refreshed.LastRefreshAt = service.timestamp()
	service.updateLifecycle(refreshed, LifecycleActive, "")
	return refreshed, nil
}

type credentialIdentity struct {
	accountID string
	userID    string
	subject   string
	email     string
}

func credentialIdentityEvidence(credential *Credential) []credentialIdentity {
	if credential == nil {
		return nil
	}
	evidence := make([]credentialIdentity, 0, 3)
	explicit := credentialIdentity{
		accountID: strings.TrimSpace(credential.AccountID),
		userID:    strings.TrimSpace(credential.UserID),
		email:     NormalizeEmail(credential.Email),
	}
	if !credentialIdentityEmpty(explicit) {
		evidence = append(evidence, explicit)
	}
	for _, token := range []string{credential.AccessToken, credential.IDToken} {
		claims := jwtClaims(token)
		if len(claims) == 0 {
			continue
		}
		authClaims, _ := claims["https://api.openai.com/auth"].(map[string]any)
		identity := credentialIdentity{
			accountID: firstStringValue(authClaims, "chatgpt_account_id", "account_id"),
			userID:    firstStringValue(authClaims, "chatgpt_user_id", "user_id"),
			subject:   strings.TrimSpace(stringValue(claims["sub"])),
			email:     NormalizeEmail(stringValue(claims["email"])),
		}
		if identity.accountID == "" {
			identity.accountID = firstStringValue(claims, "chatgpt_account_id", "account_id")
		}
		if identity.userID == "" {
			identity.userID = firstStringValue(claims, "chatgpt_user_id", "user_id")
		}
		if !credentialIdentityEmpty(identity) {
			evidence = append(evidence, identity)
		}
	}
	return evidence
}

func credentialIdentityEmpty(identity credentialIdentity) bool {
	return identity.accountID == "" && identity.userID == "" && identity.subject == "" && identity.email == ""
}

func credentialIdentityEvidenceConflicts(current, next credentialIdentity) bool {
	if current.accountID != "" && next.accountID != "" {
		if current.accountID != next.accountID {
			return true
		}
		return (current.userID != "" && next.userID != "" && current.userID != next.userID) ||
			(current.subject != "" && next.subject != "" && current.subject != next.subject)
	}
	return (current.userID != "" && next.userID != "" && current.userID != next.userID) ||
		(current.subject != "" && next.subject != "" && current.subject != next.subject) ||
		(current.email != "" && next.email != "" && current.email != next.email)
}

func credentialIdentitySetConflicts(evidence []credentialIdentity) bool {
	for i := range evidence {
		for j := i + 1; j < len(evidence); j++ {
			if credentialIdentityEvidenceConflicts(evidence[i], evidence[j]) {
				return true
			}
		}
	}
	return false
}

func credentialIdentityConflicts(existing, incoming *Credential) bool {
	currentEvidence := credentialIdentityEvidence(existing)
	nextEvidence := credentialIdentityEvidence(incoming)
	if credentialIdentitySetConflicts(currentEvidence) || credentialIdentitySetConflicts(nextEvidence) {
		return true
	}
	for _, current := range currentEvidence {
		for _, next := range nextEvidence {
			if credentialIdentityEvidenceConflicts(current, next) {
				return true
			}
		}
	}
	return false
}

// EnsureCredentialRuntimeIDs restores or creates the stable browser identity
// fields required by login, refresh, and runtime requests.
func EnsureCredentialRuntimeIDs(credential *Credential, reader io.Reader) error {
	return EnsureCredentialRuntimeIDsForURL(credential, reader, AuthBaseURL)
}

// EnsureCredentialRuntimeIDsForURL restores a scoped device cookie or creates
// the stable browser identity required for the supplied ChatGPT origin.
func EnsureCredentialRuntimeIDsForURL(credential *Credential, reader io.Reader, rawURL string) error {
	if credential == nil {
		return nil
	}
	if strings.TrimSpace(credential.DeviceID) == "" {
		deviceID, err := credentialCookieValueForURL(credential.Cookies, rawURL, "oai-did")
		if err != nil {
			return err
		}
		credential.DeviceID = deviceID
	}
	var err error
	if strings.TrimSpace(credential.DeviceID) == "" {
		credential.DeviceID, err = GenerateDeviceID(reader)
		if err != nil {
			return err
		}
	}
	if strings.TrimSpace(credential.SessionID) == "" {
		credential.SessionID, err = GenerateDeviceID(reader)
		if err != nil {
			return err
		}
	}
	resolveCredentialPersona(credential, "")
	resolveCredentialBrowserEnvironment(credential, "")
	return nil
}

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

func (service *Service) loginCredential(input LoginInput) *Credential {
	credential := cloneCredential(input.Credential)
	credential.Type = Provider
	if strings.TrimSpace(input.Email) != "" {
		credential.Email = strings.TrimSpace(input.Email)
	}
	if input.Password != "" {
		credential.Password = input.Password
	}
	if strings.TrimSpace(input.TOTPSecret) != "" {
		credential.TOTPSecret = strings.TrimSpace(input.TOTPSecret)
	}
	if strings.TrimSpace(credential.Persona.Profile) == "" {
		credential.Persona = service.options.Persona
	}
	credential.Persona = normalizePersona(credential.Persona)
	if credential.Cookies == nil {
		credential.Cookies = []Cookie{}
	}
	return credential
}

func cloneCredential(source *Credential) *Credential {
	if source == nil {
		return &Credential{Type: Provider, Cookies: []Cookie{}}
	}
	clone := *source
	clone.Cookies = append([]Cookie(nil), source.Cookies...)
	clone.WebAuthn = cloneWebAuthnCredential(source.WebAuthn)
	clone.AdvancedAccountSecurity = CloneAdvancedAccountSecurityCredential(source.AdvancedAccountSecurity)
	if source.BrowserEnvironment != nil {
		identity := *source.BrowserEnvironment
		clone.BrowserEnvironment = &identity
	}
	return &clone
}

func (service *Service) loginFailure(credential *Credential, relogin bool, authError *AuthError) (*Credential, error) {
	service.applyFailure(credential, authError, relogin)
	return credential, authError
}

func (service *Service) applyFailure(credential *Credential, authError *AuthError, relogin bool) {
	var computeErr *SentinelComputeError
	if errors.As(authError, &computeErr) {
		return
	}
	if credential == nil || authError == nil {
		return
	}
	state := authError.State
	if relogin && state == LifecycleLoginPending {
		state = LifecycleReloginPending
		authError.State = state
		authError.LifecycleState = state
	}
	service.updateLifecycle(credential, state, authError.Code)
	credential.RecordLifecycleFailure(authError)
}

func (service *Service) updateLifecycle(credential *Credential, state LifecycleState, reason string) {
	credential.LifecycleState = state
	credential.LifecycleReason = reason
	credential.LifecycleUpdatedAt = service.timestamp()
	credential.RecordLifecycleFailure(nil)
}

func (service *Service) timestamp() string {
	return service.options.Now().UTC().Format(time.RFC3339)
}

func ensureAuthError(err error, defaultState LifecycleState) *AuthError {
	var computeErr *SentinelComputeError
	if errors.As(err, &computeErr) {
		return newAuthError("sentinel_compute_unavailable", defaultState, 0, false, false, "Sentinel computation is unavailable", err)
	}
	if authError, ok := AsAuthError(err); ok {
		return authError
	}
	return networkAuthError("authentication_network_error", defaultState, err)
}

func networkAuthError(code string, state LifecycleState, err error) *AuthError {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		message := "authentication acquisition was canceled"
		code = "acquisition_canceled"
		if errors.Is(err, context.DeadlineExceeded) {
			code = "acquisition_deadline_exceeded"
			message = "authentication acquisition deadline exceeded"
		}
		authError := newAuthError(code, state, 0, true, false, message, err)
		if requestError, ok := loginRequestErrorDetails(err); ok {
			authError.Status = requestError.status
			authError.StatusCode = requestError.status
			authError.FailureStage = requestError.stage
			authError.Attempts = requestError.attempts
		}
		return authError
	}
	if requestError, ok := loginRequestErrorDetails(err); ok {
		if requestError.cloudflare {
			authError := newAuthError(
				"cloudflare_challenge",
				state,
				requestError.status,
				true,
				false,
				"Cloudflare challenge blocked authentication",
				err,
			)
			authError.FailureStage = requestError.stage
			authError.Attempts = requestError.attempts
			if diagnostic := requestError.diagnostic; diagnostic != nil {
				authError.DiagnosticCode = diagnostic.DiagnosticCode
				authError.ResponseType = diagnostic.ResponseType
				authError.ContentType = diagnostic.ContentType
				authError.CFRay = diagnostic.CFRay
				authError.TargetHost = diagnostic.TargetHost
				authError.TargetPath = diagnostic.TargetPath
				authError.ResponseBytes = diagnostic.ResponseBytes
			}
			return authError
		}
		authError := newAuthError(code, state, requestError.status, true, false, "network request failed", err)
		authError.FailureStage = requestError.stage
		authError.Attempts = requestError.attempts
		return authError
	}
	return newAuthError(code, state, 0, true, false, "network request failed", err)
}

func loginFailureStage(code string) string {
	code = strings.ToLower(strings.TrimSpace(code))
	switch {
	case strings.HasPrefix(code, "authorize_continue"):
		return "authorize_continue"
	case strings.HasPrefix(code, "authorize_redirect"):
		return "authorize_redirect"
	case strings.HasPrefix(code, "authorize"):
		return "authorize"
	case strings.HasPrefix(code, "password"):
		return "password_verify"
	case strings.HasPrefix(code, "mfa"), strings.Contains(code, "totp"):
		return "mfa_verify"
	case strings.HasPrefix(code, "passkey_challenge"):
		return "passkey_challenge"
	case strings.HasPrefix(code, "passkey_credential"), strings.HasPrefix(code, "passkey_verification"):
		return "passkey_verify"
	case strings.HasPrefix(code, "passkey_session"):
		return "passkey_session"
	case strings.HasPrefix(code, "api798_email_otp"):
		return "email_otp_validate"
	case strings.HasPrefix(code, "api798"):
		return "api798_poll"
	case strings.HasPrefix(code, "login_method"), strings.HasPrefix(code, "password_missing"):
		return "login_method"
	case strings.HasPrefix(code, "token_exchange"), strings.HasPrefix(code, "token_response"):
		return "token_exchange"
	case strings.HasPrefix(code, "oauth_redirect"), strings.HasPrefix(code, "invalid_state"):
		return "oauth_redirect"
	case strings.HasPrefix(code, "sentinel"):
		return "sentinel"
	case strings.HasPrefix(code, "client_"), strings.HasPrefix(code, "cookie_"), strings.HasPrefix(code, "login_proxy"):
		return "client_initialization"
	default:
		return ""
	}
}

type apiEnvelope struct {
	ContinueURL string
	PageType    string
	Payload     map[string]any
}

func parseAPIEnvelope(payload []byte) apiEnvelope {
	var decoded map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		return apiEnvelope{}
	}
	envelope := apiEnvelope{ContinueURL: stringValue(decoded["continue_url"])}
	if page, ok := decoded["page"].(map[string]any); ok {
		envelope.PageType = stringValue(page["type"])
		if payload, okPayload := page["payload"].(map[string]any); okPayload {
			envelope.Payload = payload
			if strings.TrimSpace(envelope.ContinueURL) == "" && normalizeCode(envelope.PageType) == "external_url" {
				envelope.ContinueURL = stringValue(payload["url"])
			}
		}
	}
	if envelope.Payload == nil {
		envelope.Payload = decoded
	} else {
		mergeMFAHints(envelope.Payload, decoded)
	}
	return envelope
}

func parseAuthorizationEnvelope(response *fhttp.Response, payload []byte) apiEnvelope {
	envelope := parseAPIEnvelope(payload)
	if challenge, ok := mfaChallengeFromURL(envelope.ContinueURL); ok {
		if envelope.Payload == nil {
			envelope.Payload = make(map[string]any)
		}
		mergeMFAHints(envelope.Payload, challenge.Payload)
		if strings.TrimSpace(envelope.PageType) == "" {
			envelope.PageType = challenge.PageType
		}
	}
	requestURL := responseRequestURL(response)
	if challenge, ok := mfaChallengeFromURL(requestURL); ok {
		if envelope.Payload == nil {
			envelope.Payload = challenge.Payload
		} else {
			mergeMFAHints(envelope.Payload, challenge.Payload)
		}
		if strings.TrimSpace(envelope.ContinueURL) == "" {
			if strings.TrimSpace(envelope.PageType) == "" {
				envelope.ContinueURL = challenge.ContinueURL
				envelope.PageType = challenge.PageType
			} else if isMFAChallenge(envelope.PageType, "") {
				envelope.ContinueURL = challenge.ContinueURL
			}
		}
		return envelope
	}
	if strings.TrimSpace(envelope.PageType) == "" && strings.TrimSpace(envelope.ContinueURL) == "" {
		parsedURL, err := url.Parse(requestURL)
		if err != nil {
			return envelope
		}
		if authError := classifyPageType(parsedURL.Path); authError != nil {
			envelope.PageType = parsedURL.Path
			envelope.ContinueURL = requestURL
		}
	}
	return envelope
}

func mergeMFAHints(target, source map[string]any) {
	if target == nil || source == nil {
		return
	}
	for _, key := range []string{
		"mfa_request_id", "mfaRequestId", "factor_id", "factorId", "factor_type", "factorType",
		"factors", "mfa_factors", "mfa_challenge_factors",
		"oai-client-auth-session", "client_auth_session", "auth_session",
	} {
		if _, exists := target[key]; exists {
			continue
		}
		if value, found := source[key]; found {
			target[key] = value
		}
	}
	factorType := firstNonEmptyString(stringValue(source["factor_type"]), stringValue(source["factorType"]), stringValue(source["type"]))
	if isMFAFactorType(factorType) {
		for _, key := range []string{"id", "type"} {
			if _, exists := target[key]; exists {
				continue
			}
			if value, found := source[key]; found {
				target[key] = value
			}
		}
	}
}

func isMFAFactorType(value string) bool {
	return normalizeMFAFactorType(value) != ""
}

func (service *Service) ensureAPI798EmailOTPChallenge(
	ctx context.Context,
	client *Client,
	mailbox *api798MailboxSession,
	envelope apiEnvelope,
	referer string,
	issuedAt time.Time,
	pendingState LifecycleState,
) (time.Time, bool, *AuthError) {
	if isEmailOTPChallenge(envelope.PageType, envelope.ContinueURL) {
		return issuedAt, true, nil
	}
	if !shouldStartAPI798EmailOTP(envelope.PageType, envelope.ContinueURL) {
		return issuedAt, false, nil
	}
	if mailbox == nil {
		return issuedAt, false, api798AuthError("api798_url_missing", http.StatusBadRequest, false, true, "api798_poll", nil)
	}
	if authError := mailbox.prepare(ctx); authError != nil {
		return issuedAt, false, authError
	}
	referer = service.api798ChallengeReferer(envelope, referer)
	headers := authorizationNavigationHeaders(referer)
	issuedAt = service.options.Now().Add(-api798MailClockSkew)
	response, payload, errRequest := client.DoFollow(
		ctx,
		http.MethodGet,
		service.options.AuthBaseURL+"/api/accounts/email-otp/send",
		headers,
		nil,
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_send"
		return issuedAt, false, authError
	}
	statusCode := responseStatusCode(response)
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return issuedAt, false, authError
	}
	if authError := classifyAPI798EmailOTPActivationResponse("email_otp_send", statusCode, payload, pendingState); authError != nil {
		return issuedAt, false, authError
	}

	response, payload, errRequest = client.DoFollow(
		ctx,
		http.MethodGet,
		service.options.AuthBaseURL+"/email-verification",
		headers,
		nil,
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_page"
		return issuedAt, false, authError
	}
	statusCode = responseStatusCode(response)
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return issuedAt, false, authError
	}
	if authError := classifyAPI798EmailOTPActivationResponse("email_otp_page", statusCode, payload, pendingState); authError != nil {
		return issuedAt, false, authError
	}
	return issuedAt, true, nil
}

func classifyAPI798EmailOTPActivationResponse(stage string, status int, payload []byte, pendingState LifecycleState) *AuthError {
	authError := classifyHTTPResponse(stage, status, payload, pendingState)
	if authError == nil {
		return nil
	}
	if authError.State == LifecycleDead {
		return authError
	}
	if isConfirmedAPI798EmailOTPUnavailable(status, payload) {
		return api798AuthError("api798_email_otp_unavailable", status, false, true, stage, nil)
	}
	if status >= http.StatusBadRequest && status < http.StatusInternalServerError && authError.State == pendingState {
		retryable := *authError
		retryable.Retryable = true
		retryable.Terminal = false
		retryable.Message = "email OTP challenge is temporarily unavailable"
		return &retryable
	}
	return authError
}

func isConfirmedAPI798EmailOTPUnavailable(status int, payload []byte) bool {
	switch status {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusGone:
		return true
	}
	normalized := strings.ToLower(strings.TrimSpace(string(payload)))
	if normalized == "" {
		return false
	}
	for _, marker := range []string{
		"email_otp_unavailable",
		"email_otp_not_available",
		"email_otp_not_supported",
		"email_otp_disabled",
		"email otp unavailable",
		"email otp not available",
		"email otp not supported",
		"email otp disabled",
	} {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	return normalized == "unavailable" || normalized == "unsupported"
}

func (service *Service) api798ChallengeReferer(envelope apiEnvelope, fallback string) string {
	for _, candidate := range []string{envelope.ContinueURL, fallback} {
		if strings.TrimSpace(candidate) == "" {
			continue
		}
		candidate = resolveURL(service.options.AuthBaseURL, candidate)
		if validateOAuthContinuationOrigin(candidate, service.options.AuthBaseURL) != nil {
			continue
		}
		return candidate
	}
	return service.options.AuthBaseURL + "/log-in"
}

func shouldStartAPI798EmailOTP(pageType, continueURL string) bool {
	if isPasswordChallenge(pageType, continueURL) {
		return true
	}
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return strings.Contains(normalizedPage, "passkey") || strings.Contains(normalizedPage, "webauthn") ||
		strings.Contains(normalizedURL, "/passkey") || strings.Contains(normalizedURL, "/webauthn")
}

func authorizationNavigationHeaders(referer string) map[string]string {
	return map[string]string{
		"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
		"cache-control":             "no-cache",
		"pragma":                    "no-cache",
		"referer":                   strings.TrimSpace(referer),
		"sec-fetch-dest":            "document",
		"sec-fetch-mode":            "navigate",
		"sec-fetch-site":            "same-origin",
		"sec-fetch-user":            "?1",
		"upgrade-insecure-requests": "1",
	}
}

func responseStatusCode(response *fhttp.Response) int {
	if response == nil {
		return 0
	}
	return response.StatusCode
}

func (service *Service) completeAPI798EmailOTP(
	ctx context.Context,
	client *Client,
	sentinel *Sentinel,
	beginObserver SentinelObserverStarter,
	credential *Credential,
	relogin bool,
	pendingState LifecycleState,
	mailbox *api798MailboxSession,
	issuedAt time.Time,
	deviceID string,
	expectedState string,
	codeVerifier string,
) (*Credential, error) {
	return service.completeAPI798EmailOTPAttempt(
		ctx, client, sentinel, beginObserver, credential, relogin, pendingState,
		mailbox, issuedAt, deviceID, expectedState, codeVerifier, DefaultAPI798OTPAttempts,
	)
}

func (service *Service) completeAPI798EmailOTPAttempt(
	ctx context.Context,
	client *Client,
	sentinel *Sentinel,
	beginObserver SentinelObserverStarter,
	credential *Credential,
	relogin bool,
	pendingState LifecycleState,
	mailbox *api798MailboxSession,
	issuedAt time.Time,
	deviceID string,
	expectedState string,
	codeVerifier string,
	attemptsRemaining int,
) (*Credential, error) {
	if mailbox == nil {
		return service.loginFailure(credential, relogin, api798AuthError("api798_url_missing", http.StatusBadRequest, false, true, "api798_poll", nil))
	}
	verificationCode, authError := mailbox.waitForCode(ctx, issuedAt)
	if authError != nil {
		return service.loginFailure(credential, relogin, authError)
	}
	sentinelHeaders, errSentinel := sentinel.Headers(ctx, "email_otp_validate", beginObserver)
	if errSentinel != nil {
		return service.loginFailure(credential, relogin, ensureAuthError(errSentinel, pendingState))
	}
	headers := service.apiHeaders(deviceID, service.options.AuthBaseURL+"/email-verification", sentinelHeaders.Token)
	if sentinelHeaders.SOToken != "" {
		headers["openai-sentinel-so-token"] = sentinelHeaders.SOToken
	}
	response, payload, errRequest := client.DoJSONOnce(
		ctx,
		false,
		http.MethodPost,
		service.options.AuthBaseURL+"/api/accounts/email-otp/validate",
		headers,
		map[string]string{"code": verificationCode},
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_validate"
		return service.loginFailure(credential, relogin, authError)
	}
	response, payload, authorizationCode, errRedirect := service.followAuthorizationRedirects(
		ctx, client, response, payload, expectedState, pendingState,
	)
	if errRedirect != nil {
		return service.loginFailure(credential, relogin, ensureAuthError(errRedirect, pendingState))
	}
	if authorizationCode != "" {
		return service.finishLogin(ctx, client, credential, relogin, authorizationCode, codeVerifier)
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return service.loginFailure(credential, relogin, authError)
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	envelope := parseAuthorizationEnvelope(response, payload)
	if isRejectedAPI798EmailOTP(statusCode, payload, envelope) {
		if attemptsRemaining > 1 {
			if authError = mailbox.prepare(ctx); authError != nil {
				return service.loginFailure(credential, relogin, authError)
			}
			resentAt := service.options.Now().Add(-api798MailClockSkew)
			if authError = service.resendAPI798EmailOTP(ctx, client, deviceID, pendingState); authError != nil {
				return service.loginFailure(credential, relogin, authError)
			}
			return service.completeAPI798EmailOTPAttempt(
				ctx, client, sentinel, beginObserver, credential, relogin, pendingState,
				mailbox, resentAt, deviceID, expectedState, codeVerifier, attemptsRemaining-1,
			)
		}
		authError := api798AuthError("api798_email_otp_rejected", statusCode, true, false, "email_otp_validate", nil)
		return service.loginFailure(credential, relogin, authError)
	}
	if authError := classifyHTTPResponse("email_otp_validate", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "email_otp_validate"
		return service.loginFailure(credential, relogin, authError)
	}
	if code, matched, callbackError := parseOAuthCallback(responseRequestURL(response), service.options.RedirectURL, expectedState); matched {
		if callbackError != nil {
			return service.loginFailure(credential, relogin, callbackError)
		}
		return service.finishLogin(ctx, client, credential, relogin, code, codeVerifier)
	}
	if envelope.ContinueURL == "" {
		authError := api798AuthError("api798_email_otp_rejected", statusCode, false, true, "email_otp_validate", nil)
		return service.loginFailure(credential, relogin, authError)
	}
	code, errFollow := service.followOAuthCode(ctx, client, envelope.ContinueURL, expectedState, pendingState)
	if errFollow != nil {
		return service.loginFailure(credential, relogin, ensureAuthError(errFollow, pendingState))
	}
	return service.finishLogin(ctx, client, credential, relogin, code, codeVerifier)
}

func (service *Service) resendAPI798EmailOTP(ctx context.Context, client *Client, deviceID string, pendingState LifecycleState) *AuthError {
	response, payload, errRequest := client.DoJSONOnce(
		ctx,
		false,
		http.MethodPost,
		service.options.AuthBaseURL+"/api/accounts/email-otp/resend",
		service.apiHeaders(deviceID, service.options.AuthBaseURL+"/email-verification", ""),
		map[string]any{},
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_resend"
		return authError
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	if authError := classifyHTTPResponse("email_otp_resend", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "email_otp_resend"
		return authError
	}
	return nil
}

func isRejectedAPI798EmailOTP(statusCode int, payload []byte, envelope apiEnvelope) bool {
	if isAPI798OTPChallengeResponse(statusCode) && isEmailOTPChallenge(envelope.PageType, envelope.ContinueURL) {
		return true
	}
	return isRejectedAPI798OTPStatus(statusCode, payload)
}

func (service *Service) verifyAPI798MFAEmailChallenge(
	ctx context.Context,
	client *Client,
	mailbox *api798MailboxSession,
	deviceID string,
	challenge apiEnvelope,
	pendingState LifecycleState,
) (apiEnvelope, error) {
	if mailbox == nil {
		return apiEnvelope{}, api798AuthError("api798_url_missing", http.StatusBadRequest, false, true, "api798_poll", nil)
	}
	factorID, requestID := selectMFAFactor(challenge.Payload, "email")
	if factorID == "" {
		factorID = "email-otp"
		requestID = mfaRequestID(challenge.Payload)
	}
	for attempt := 1; attempt <= DefaultAPI798OTPAttempts; attempt++ {
		if authError := mailbox.prepare(ctx); authError != nil {
			return apiEnvelope{}, authError
		}
		issuedAt := service.options.Now().Add(-api798MailClockSkew)
		if authError := service.issueAPI798MFAEmailChallenge(
			ctx, client, deviceID, challenge, factorID, requestID, attempt > 1, pendingState,
		); authError != nil {
			return apiEnvelope{}, authError
		}
		verificationCode, authError := mailbox.waitForCode(ctx, issuedAt)
		if authError != nil {
			return apiEnvelope{}, authError
		}
		verified, rejected, authError := service.verifyAPI798MFAEmailCode(
			ctx, client, deviceID, challenge, factorID, requestID, verificationCode, pendingState,
		)
		if authError != nil {
			return apiEnvelope{}, authError
		}
		if !rejected {
			return verified, nil
		}
	}
	return apiEnvelope{}, api798AuthError("api798_email_otp_rejected", http.StatusBadRequest, true, false, "mfa_email_otp_verify", nil)
}

func (service *Service) issueAPI798MFAEmailChallenge(
	ctx context.Context,
	client *Client,
	deviceID string,
	challenge apiEnvelope,
	factorID string,
	requestID string,
	forceFresh bool,
	pendingState LifecycleState,
) *AuthError {
	body := map[string]any{
		"id":                    factorID,
		"type":                  "email",
		"force_fresh_challenge": forceFresh,
	}
	if requestID != "" {
		body["mfa_request_id"] = requestID
	}
	referer := resolveURL(service.options.AuthBaseURL, challenge.ContinueURL)
	response, payload, errRequest := client.DoJSONOnce(
		ctx,
		false,
		http.MethodPost,
		service.options.AuthBaseURL+"/api/accounts/mfa/issue_challenge",
		service.mfaHeaders(deviceID, referer),
		body,
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "mfa_email_otp_issue"
		return authError
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	if authError := classifyHTTPResponse("mfa_email_otp_issue", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "mfa_email_otp_issue"
		return authError
	}
	return nil
}

func (service *Service) verifyAPI798MFAEmailCode(
	ctx context.Context,
	client *Client,
	deviceID string,
	challenge apiEnvelope,
	factorID string,
	requestID string,
	verificationCode string,
	pendingState LifecycleState,
) (apiEnvelope, bool, *AuthError) {
	body := map[string]any{"id": factorID, "type": "email", "code": verificationCode}
	if requestID != "" {
		body["mfa_request_id"] = requestID
	}
	referer := resolveURL(service.options.AuthBaseURL, challenge.ContinueURL)
	if strings.TrimSpace(challenge.ContinueURL) == "" {
		referer = service.options.AuthBaseURL + "/mfa-challenge/" + url.PathEscape(factorID)
	}
	targetURL := service.options.AuthBaseURL + "/api/accounts/mfa/verify"
	var response *fhttp.Response
	var payload []byte
	for redirects := 0; ; redirects++ {
		var errRequest error
		response, payload, errRequest = client.DoJSONOnce(
			ctx,
			false,
			http.MethodPost,
			targetURL,
			service.mfaHeaders(deviceID, referer),
			body,
		)
		if errRequest != nil {
			authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
			authError.FailureStage = "mfa_email_otp_verify"
			return apiEnvelope{}, false, authError
		}
		if response == nil || !isChatGPTWebRedirectStatus(response.StatusCode) {
			break
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			break
		}
		nextURL := resolveURL(targetURL, location)
		if response.StatusCode != http.StatusTemporaryRedirect && response.StatusCode != http.StatusPermanentRedirect {
			return apiEnvelope{ContinueURL: nextURL}, false, nil
		}
		if authError := validateOAuthContinuationOrigin(nextURL, service.options.AuthBaseURL); authError != nil {
			return apiEnvelope{}, false, authError
		}
		if redirects >= 9 {
			authError := newAuthError("oauth_redirect_limit", pendingState, response.StatusCode, true, false, "MFA redirect limit exceeded", nil)
			authError.FailureStage = "mfa_email_otp_verify"
			return apiEnvelope{}, false, authError
		}
		referer = targetURL
		targetURL = nextURL
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return apiEnvelope{}, false, authError
	}
	verified := parseAuthorizationEnvelope(response, payload)
	if isRejectedAPI798MFAEmailOTP(statusCode, payload, verified) {
		return apiEnvelope{}, true, nil
	}
	if authError := classifyHTTPResponse("mfa_email_otp_verify", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "mfa_email_otp_verify"
		return apiEnvelope{}, false, authError
	}
	if authError := classifyPageType(verified.PageType); authError != nil {
		if authError.Code == "passkey_required" {
			authError = api798AuthError("api798_email_otp_unavailable", statusCode, false, true, "mfa_email_otp_verify", nil)
		}
		return apiEnvelope{}, false, authError
	}
	return verified, false, nil
}

func isRejectedAPI798MFAEmailOTP(statusCode int, payload []byte, envelope apiEnvelope) bool {
	if isAPI798OTPChallengeResponse(statusCode) && isMFAChallenge(envelope.PageType, envelope.ContinueURL) {
		return true
	}
	return isRejectedAPI798OTPStatus(statusCode, payload)
}

func isAPI798OTPChallengeResponse(statusCode int) bool {
	return statusCode >= http.StatusOK && statusCode < http.StatusMultipleChoices ||
		statusCode == http.StatusBadRequest || statusCode == http.StatusUnauthorized
}

func isRejectedAPI798OTPStatus(statusCode int, payload []byte) bool {
	if statusCode != http.StatusBadRequest && statusCode != http.StatusUnauthorized {
		return false
	}
	normalizedPayload := strings.ToLower(string(payload))
	return statusCode == http.StatusUnauthorized ||
		strings.Contains(normalizedPayload, "wrong_email_otp_code") ||
		strings.Contains(normalizedPayload, "wrong code") ||
		strings.Contains(normalizedPayload, "invalid code") ||
		strings.Contains(normalizedPayload, "invalid_otp") ||
		strings.Contains(normalizedPayload, "otp_invalid") ||
		strings.Contains(normalizedPayload, "expired_otp") ||
		strings.Contains(normalizedPayload, "otp_expired") ||
		strings.Contains(normalizedPayload, "verification_code_invalid")
}

func mfaRequestID(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	requestID := firstNonEmptyString(stringValue(payload["mfa_request_id"]), stringValue(payload["mfaRequestId"]))
	if requestID != "" {
		return requestID
	}
	for _, key := range []string{"oai-client-auth-session", "client_auth_session", "auth_session"} {
		if session, ok := payload[key].(map[string]any); ok {
			if requestID = mfaRequestID(session); requestID != "" {
				return requestID
			}
		}
	}
	return ""
}

func isEmailOTPChallenge(pageType, continueURL string) bool {
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return (strings.Contains(normalizedPage, "email") &&
		(strings.Contains(normalizedPage, "otp") || strings.Contains(normalizedPage, "verification") || strings.Contains(normalizedPage, "code"))) ||
		strings.Contains(normalizedPage, "passwordless") || strings.Contains(normalizedURL, "/email-verification")
}

func (service *Service) verifyTOTPChallenge(ctx context.Context, client *Client, credential *Credential, deviceID string, challenge apiEnvelope) (apiEnvelope, error) {
	factorID, requestID := selectMFAFactor(challenge.Payload, "totp")
	if factorID == "" {
		return apiEnvelope{}, unsupportedMFAError(challenge.Payload)
	}
	if strings.TrimSpace(credential.TOTPSecret) == "" {
		return apiEnvelope{}, newAuthError("totp_required", LifecycleInteractionRequired, 0, false, true, "authentication requires a TOTP secret", nil)
	}
	code, err := GenerateTOTP(credential.TOTPSecret, service.options.Now())
	if err != nil {
		return apiEnvelope{}, newAuthError("invalid_totp_secret", LifecycleReauthRequired, 0, false, true, "TOTP secret is invalid", err)
	}
	body := map[string]any{
		"id":   factorID,
		"type": "totp",
		"code": code,
	}
	if requestID != "" {
		body["mfa_request_id"] = requestID
	}
	referer := resolveURL(service.options.AuthBaseURL, challenge.ContinueURL)
	if strings.TrimSpace(challenge.ContinueURL) == "" {
		referer = service.options.AuthBaseURL + "/mfa-challenge/" + url.PathEscape(factorID)
	}
	targetURL := service.options.AuthBaseURL + "/api/accounts/mfa/verify"
	var response *fhttp.Response
	var payload []byte
	for redirects := 0; ; redirects++ {
		response, payload, err = client.DoJSONOnce(ctx, false, http.MethodPost,
			targetURL, service.mfaHeaders(deviceID, referer), body)
		if err != nil {
			return apiEnvelope{}, networkAuthError("mfa_verify_network_error", LifecycleLoginPending, err)
		}
		if response.StatusCode < http.StatusMultipleChoices || response.StatusCode >= http.StatusBadRequest {
			break
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			break
		}
		nextURL := resolveURL(targetURL, location)
		if response.StatusCode != http.StatusTemporaryRedirect && response.StatusCode != http.StatusPermanentRedirect {
			return apiEnvelope{ContinueURL: nextURL}, nil
		}
		if authError := validateOAuthContinuationOrigin(nextURL, service.options.AuthBaseURL); authError != nil {
			return apiEnvelope{ContinueURL: nextURL}, nil
		}
		if redirects >= 9 {
			return apiEnvelope{}, newAuthError("oauth_redirect_limit", LifecycleLoginPending, response.StatusCode, true, false, "MFA redirect limit exceeded", nil)
		}
		referer = targetURL
		targetURL = nextURL
	}
	if authError := classifyHTTPResponse("mfa_verify", response.StatusCode, payload, LifecycleLoginPending); authError != nil {
		return apiEnvelope{}, authError
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return apiEnvelope{}, authError
	}
	verified := parseAuthorizationEnvelope(response, payload)
	if isMFAChallenge(verified.PageType, verified.ContinueURL) {
		return apiEnvelope{}, newAuthError("invalid_totp", LifecycleReauthRequired, response.StatusCode, false, true, "TOTP was rejected", nil)
	}
	if authError := classifyPageType(verified.PageType); authError != nil {
		return apiEnvelope{}, authError
	}
	return verified, nil
}

func (service *Service) mfaHeaders(deviceID, referer string) map[string]string {
	return map[string]string{
		"accept":         "application/json",
		"content-type":   "application/json",
		"oai-device-id":  deviceID,
		"origin":         service.options.AuthBaseURL,
		"referer":        referer,
		"sec-fetch-dest": "empty",
		"sec-fetch-mode": "cors",
		"sec-fetch-site": "same-origin",
	}
}

func isMFAChallenge(pageType, continueURL string) bool {
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return normalizedPage == "mfa_challenge" || strings.Contains(normalizedPage, "totp") || strings.Contains(normalizedURL, "/mfa")
}

func mfaChallengeFromURL(rawURL string) (apiEnvelope, bool) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return apiEnvelope{}, false
	}
	path := strings.Trim(parsedURL.EscapedPath(), "/")
	parts := strings.Split(path, "/")
	if len(parts) != 2 || !strings.EqualFold(parts[0], "mfa-challenge") {
		return apiEnvelope{}, false
	}
	factorID, err := url.PathUnescape(parts[1])
	if err != nil || strings.TrimSpace(factorID) == "" {
		return apiEnvelope{}, false
	}
	query := parsedURL.Query()
	factorType := firstNonEmptyString(query.Get("factor_type"), query.Get("factorType"), query.Get("type"))
	factorType = normalizeMFAFactorType(factorType)
	if factorType == "" {
		factorType = mfaFactorTypeFromID(factorID)
	}
	payload := map[string]any{
		"factor_id":   factorID,
		"factor_type": factorType,
	}
	if requestID := strings.TrimSpace(query.Get("mfa_request_id")); requestID != "" {
		payload["mfa_request_id"] = requestID
	}
	return apiEnvelope{
		ContinueURL: rawURL,
		PageType:    "mfa_challenge",
		Payload:     payload,
	}, true
}

func mfaFactorTypeFromID(factorID string) string {
	return normalizeMFAFactorType(factorID)
}

func normalizeMFAFactorType(value string) string {
	normalized := normalizeCode(value)
	switch {
	case normalized == "email":
		return "email"
	case normalized == "email_otp" || strings.HasPrefix(normalized, "email_otp_"):
		return "email"
	case normalized == "sms":
		return "sms"
	case normalized == "sms_otp" || strings.HasPrefix(normalized, "sms_otp_"):
		return "sms"
	case normalized == "phone":
		return "phone"
	case normalized == "phone_otp" || strings.HasPrefix(normalized, "phone_otp_"):
		return "phone"
	case normalized == "passkey" || strings.HasPrefix(normalized, "passkey_"):
		return "passkey"
	case normalized == "webauthn" || strings.HasPrefix(normalized, "webauthn_"):
		return "webauthn"
	case normalized == "totp" || strings.HasPrefix(normalized, "totp_") ||
		normalized == "authenticator" || strings.HasPrefix(normalized, "authenticator_"):
		return "totp"
	default:
		return ""
	}
}

func isPasswordChallenge(pageType, continueURL string) bool {
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return normalizedPage == "password" || normalizedPage == "login_password" ||
		strings.Contains(normalizedURL, "/log-in/password") || strings.Contains(normalizedURL, "/password-page")
}

func selectMFAFactor(payload map[string]any, factorType string) (string, string) {
	wanted := normalizeMFAFactorType(factorType)
	if payload == nil || wanted == "" {
		return "", ""
	}
	candidates := []map[string]any{payload}
	for _, key := range []string{"oai-client-auth-session", "client_auth_session", "auth_session"} {
		if session, ok := payload[key].(map[string]any); ok {
			candidates = append(candidates, session)
		}
	}
	fallbackFactorID := ""
	fallbackRequestID := ""
	for _, candidate := range candidates {
		candidateRequestID := firstNonEmptyString(stringValue(candidate["mfa_request_id"]), stringValue(candidate["mfaRequestId"]))
		for _, factorListKey := range []string{"factors", "mfa_factors", "mfa_challenge_factors"} {
			factors, ok := candidate[factorListKey].([]any)
			if !ok {
				continue
			}
			for _, item := range factors {
				factor, okFactor := item.(map[string]any)
				if !okFactor {
					continue
				}
				actualType := normalizeMFAFactorType(firstNonEmptyString(stringValue(factor["factor_type"]), stringValue(factor["type"])))
				if actualType != wanted {
					continue
				}
				factorID := firstNonEmptyString(stringValue(factor["id"]), stringValue(factor["factor_id"]), stringValue(factor["factorId"]))
				if factorID == "" {
					continue
				}
				requestID := ""
				if metadata, okMetadata := factor["metadata"].(map[string]any); okMetadata {
					requestID = firstNonEmptyString(stringValue(metadata["mfa_request_id"]), stringValue(metadata["mfaRequestId"]), stringValue(factor["mfa_request_id"]), stringValue(factor["mfaRequestId"]), candidateRequestID)
				} else {
					requestID = firstNonEmptyString(stringValue(factor["mfa_request_id"]), stringValue(factor["mfaRequestId"]), candidateRequestID)
				}
				if requestID != "" {
					return strings.TrimSpace(factorID), strings.TrimSpace(requestID)
				}
				if fallbackFactorID == "" {
					fallbackFactorID = factorID
					fallbackRequestID = requestID
				}
			}
		}
		topType := normalizeMFAFactorType(firstNonEmptyString(stringValue(candidate["factor_type"]), stringValue(candidate["factorType"]), stringValue(candidate["type"])))
		if topType == wanted {
			factorID := firstNonEmptyString(stringValue(candidate["factor_id"]), stringValue(candidate["factorId"]), stringValue(candidate["id"]))
			if factorID != "" {
				if candidateRequestID != "" {
					return strings.TrimSpace(factorID), strings.TrimSpace(candidateRequestID)
				}
				if fallbackFactorID == "" {
					fallbackFactorID = factorID
					fallbackRequestID = candidateRequestID
				}
			}
		}
	}
	return strings.TrimSpace(fallbackFactorID), strings.TrimSpace(fallbackRequestID)
}

func unsupportedMFAError(payload map[string]any) *AuthError {
	for _, factorType := range []string{"email", "sms", "phone", "passkey", "webauthn"} {
		if factorID, _ := selectMFAFactor(payload, factorType); factorID != "" {
			code := factorType + "_otp_required"
			if factorType == "sms" || factorType == "phone" {
				code = "sms_otp_required"
			} else if factorType == "passkey" || factorType == "webauthn" {
				code = "passkey_required"
			}
			return newAuthError(code, LifecycleInteractionRequired, 0, false, true, "authentication requires user interaction", nil)
		}
	}
	return newAuthError("totp_factor_missing", LifecycleInteractionRequired, 0, false, true, "MFA challenge did not provide a TOTP factor", nil)
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func classifyPagePayload(payload []byte) *AuthError {
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return authError
	}
	return classifyPageType(parseAPIEnvelope(payload).PageType)
}

func classifyPermanentAccountPayload(payload []byte) *AuthError {
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return nil
	}
	code, message := responseError(payload)
	_, hasStructuredError := decoded["error"]
	if code != "" || hasStructuredError {
		if authError := classifyPermanentAccountFields(code, message); authError != nil {
			return authError
		}
	}
	page, _ := decoded["page"].(map[string]any)
	pageType := stringValue(page["type"])
	if authError := classifyPageType(pageType); authError != nil && authError.State == LifecycleDead {
		return authError
	}
	pagePayload, _ := page["payload"].(map[string]any)
	pageCode := firstNonEmptyString(stringValue(pagePayload["code"]), stringValue(pagePayload["error"]), stringValue(pagePayload["type"]))
	pageMessage := stringValue(pagePayload["message"])
	if nestedError, ok := pagePayload["error"].(map[string]any); ok {
		pageCode = firstNonEmptyString(stringValue(nestedError["code"]), stringValue(nestedError["type"]), pageCode)
		pageMessage = firstNonEmptyString(stringValue(nestedError["message"]), pageMessage)
	}
	if errorList, ok := pagePayload["errors"].([]any); ok {
		for _, item := range errorList {
			switch typed := item.(type) {
			case map[string]any:
				code := firstNonEmptyString(stringValue(typed["code"]), stringValue(typed["type"]), stringValue(typed["error"]))
				message := firstNonEmptyString(stringValue(typed["message"]), stringValue(typed["detail"]))
				if authError := classifyPermanentAccountFields(code, message); authError != nil {
					return authError
				}
			case string:
				if authError := classifyPermanentAccountFields("", typed); authError != nil {
					return authError
				}
			}
		}
	}
	if authError := classifyPermanentAccountCode(pageCode, 0); authError != nil {
		return authError
	}
	if !strings.Contains(normalizeCode(pageType), "error") {
		return nil
	}
	return classifyPermanentAccountFields(pageCode, pageMessage)
}

func classifyPermanentAccountFields(code, message string) *AuthError {
	normalizedCode := normalizeCode(code)
	if authError := classifyPermanentAccountCode(normalizedCode, 0); authError != nil {
		return authError
	}
	message = strings.ToLower(strings.TrimSpace(message))
	normalizedMessage := normalizeCode(message)
	if normalizedMessage == "account_deactivated" || startsWithPermanentAccountStatement(message,
		"your account has been deactivated",
		"your account was deactivated",
		"this account has been deactivated",
		"this account was deactivated",
		"this account was deleted or deactivated",
		"your account was deleted or deactivated",
	) {
		return newAuthError("account_deactivated", LifecycleDead, 0, false, true, "account is deactivated", nil)
	}
	if normalizedMessage == "account_deleted" || startsWithPermanentAccountStatement(message,
		"your account has been deleted",
		"your account was deleted",
		"this account has been deleted",
		"this account was deleted",
		"you do not have an account because it has been deleted",
	) {
		return newAuthError("account_deleted", LifecycleDead, 0, false, true, "account is deleted", nil)
	}
	return nil
}

func startsWithPermanentAccountStatement(message string, statements ...string) bool {
	message = strings.TrimSpace(message)
	for _, statement := range statements {
		if message == statement || strings.HasPrefix(message, statement+".") ||
			strings.HasPrefix(message, statement+",") || strings.HasPrefix(message, statement+";") {
			return true
		}
	}
	return false
}

func classifyPermanentAccountCode(code string, status int) *AuthError {
	normalized := normalizeCode(code)
	if normalized == "account_deleted" || normalized == "deleted" {
		return newAuthError("account_deleted", LifecycleDead, status, false, true, "account is deleted", nil)
	}
	if normalized == "account_deactivated" || normalized == "deactivated" {
		return newAuthError("account_deactivated", LifecycleDead, status, false, true, "account is deactivated", nil)
	}
	return nil
}

func hasExplicitRuntimeAccountTermination(payload []byte) bool {
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return false
	}
	if explicitRuntimeAccountTerminationCode(stringValue(decoded["code"])) {
		return true
	}
	if errorValue, ok := decoded["error"]; ok && hasExplicitAccountTerminationValue(errorValue) {
		return true
	}
	page, _ := decoded["page"].(map[string]any)
	if explicitRuntimeAccountTerminationCode(stringValue(page["type"])) {
		return true
	}
	if !strings.Contains(normalizeCode(stringValue(page["type"])), "error") {
		return false
	}
	return hasExplicitAccountTerminationValue(page["payload"])
}

func hasExplicitAccountTerminationValue(value any) bool {
	switch typed := value.(type) {
	case string:
		return explicitRuntimeAccountTerminationCode(typed)
	case map[string]any:
		for key, nested := range typed {
			switch normalizeCode(key) {
			case "code", "type", "error":
				if text, ok := nested.(string); ok && explicitRuntimeAccountTerminationCode(text) {
					return true
				}
			case "message", "detail":
				if text, ok := nested.(string); ok &&
					classifyPermanentAccountFields("", text) != nil {
					return true
				}
			}
			if nestedMap, ok := nested.(map[string]any); ok && hasExplicitAccountTerminationValue(nestedMap) {
				return true
			}
			if nestedList, ok := nested.([]any); ok && hasExplicitAccountTerminationValue(nestedList) {
				return true
			}
		}
	case []any:
		for _, nested := range typed {
			if hasExplicitAccountTerminationValue(nested) {
				return true
			}
		}
	}
	return false
}

func explicitRuntimeAccountTerminationCode(value string) bool {
	switch normalizeCode(value) {
	case "account_deleted", "account_deactivated":
		return true
	default:
		return false
	}
}

func classifyPageType(pageType string) *AuthError {
	normalized := normalizeCode(pageType)
	if normalized == "" {
		return nil
	}
	var reason string
	switch {
	case strings.Contains(normalized, "totp") || strings.Contains(normalized, "authenticator") || strings.Contains(normalized, "mfa"):
		reason = "totp_required"
	case strings.Contains(normalized, "email") && (strings.Contains(normalized, "otp") || strings.Contains(normalized, "verification") || strings.Contains(normalized, "code")):
		reason = "email_otp_required"
	case strings.Contains(normalized, "sms") || (strings.Contains(normalized, "phone") && (strings.Contains(normalized, "otp") || strings.Contains(normalized, "verification") || strings.Contains(normalized, "code"))):
		reason = "sms_otp_required"
	case strings.Contains(normalized, "passkey") || strings.Contains(normalized, "webauthn"):
		reason = "passkey_required"
	case strings.Contains(normalized, "browser") && (strings.Contains(normalized, "confirm") || strings.Contains(normalized, "verification") || strings.Contains(normalized, "approval")):
		reason = "browser_confirmation_required"
	case strings.Contains(normalized, "turnstile"):
		reason = "turnstile_required"
	case strings.Contains(normalized, "arkose"):
		reason = "arkose_required"
	case normalized == "account_deactivated" || normalized == "deactivated":
		return newAuthError("account_deactivated", LifecycleDead, 0, false, true, "account is deactivated", nil)
	case normalized == "account_deleted" || normalized == "deleted":
		return newAuthError("account_deleted", LifecycleDead, 0, false, true, "account is deleted", nil)
	}
	if reason == "" {
		return nil
	}
	return newAuthError(reason, LifecycleInteractionRequired, 0, false, true, "authentication requires user interaction", nil)
}

func classifyHTTPResponse(stage string, status int, payload []byte, defaultState LifecycleState) (result *AuthError) {
	defer func() {
		if result != nil && result.FailureStage == "" {
			result.FailureStage = stage
		}
	}()
	if status >= 200 && status < 300 {
		return nil
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		authError.Status = status
		authError.StatusCode = status
		return authError
	}
	code, message := responseError(payload)
	normalized := normalizeCode(code)
	if authError := classifyPermanentAccountCode(normalized, status); authError != nil {
		return authError
	}
	if normalized == "" && strings.TrimSpace(message) == "" {
		if authError := classifyPermanentAccountFields(string(payload), string(payload)); authError != nil {
			authError.Status = status
			authError.StatusCode = status
			return authError
		}
	}
	messageLower := strings.ToLower(message)
	if normalized == "" {
		normalized = normalizeCode(stage + "_failed")
	}
	if normalized == "cloudflare_challenge" {
		return newAuthError(normalized, defaultState, status, true, false, "Cloudflare challenge blocked authentication", nil)
	}
	if status == http.StatusRequestTimeout || status == http.StatusTooEarly || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError {
		return newAuthError(normalized, defaultState, status, true, false, "upstream authentication service is temporarily unavailable", nil)
	}
	if normalized == "password_reset_required" {
		return newAuthError(normalized, LifecycleInteractionRequired, status, false, true, "upstream requires a password reset; the current password cannot complete login", nil)
	}
	if stage == "mfa_verify" && normalized == "incorrect_code" {
		return newAuthError(normalized, LifecycleReauthRequired, status, false, true, "authenticator verification code was rejected", nil)
	}
	if normalized == "invalid_grant" || normalized == "app_session_terminated" {
		return newAuthError(normalized, LifecycleReauthRequired, status, false, true, "authentication must be renewed", nil)
	}
	if normalized == "interaction_required" {
		return newAuthError(normalized, LifecycleInteractionRequired, status, false, true, "authentication requires user interaction", nil)
	}
	if normalized == "reauth_required" {
		return newAuthError(normalized, LifecycleReauthRequired, status, false, true, "authentication must be renewed", nil)
	}
	if normalized == "invalid_password" || normalized == "invalid_credentials" || normalized == "wrong_password" ||
		strings.Contains(messageLower, "invalid credentials") || strings.Contains(messageLower, "wrong password") {
		return newAuthError("invalid_password", LifecycleReauthRequired, status, false, true, "password was rejected", nil)
	}
	if normalized == "invalid_totp" || strings.Contains(normalized, "invalid_otp") {
		return newAuthError("invalid_totp", LifecycleReauthRequired, status, false, true, "TOTP was rejected", nil)
	}
	if strings.Contains(normalized, "turnstile") || strings.Contains(normalized, "arkose") {
		return newAuthError(normalized, LifecycleInteractionRequired, status, false, true, "interactive challenge is required", nil)
	}
	if status == http.StatusForbidden {
		return newAuthError("authentication_forbidden", defaultState, status, true, false, "authentication was forbidden without explicit credential failure evidence", nil)
	}
	if stage == "mfa_verify" && (status == http.StatusBadRequest || status == http.StatusUnauthorized) {
		return newAuthError("invalid_totp", LifecycleReauthRequired, status, false, true, "TOTP was rejected", nil)
	}
	if stage == "password_verify" && (status == http.StatusBadRequest || status == http.StatusUnauthorized) {
		return newAuthError("invalid_password", LifecycleReauthRequired, status, false, true, "password was rejected", nil)
	}
	return newAuthError(normalized, defaultState, status, false, true, "authentication request was rejected", nil)
}

func responseError(payload []byte) (string, string) {
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return "", ""
	}
	message := stringValue(decoded["error_description"])
	if message == "" {
		message = stringValue(decoded["message"])
	}
	switch value := decoded["error"].(type) {
	case string:
		return value, message
	case map[string]any:
		code := stringValue(value["code"])
		if code == "" {
			code = stringValue(value["type"])
		}
		if message == "" {
			message = stringValue(value["message"])
		}
		return code, message
	}
	return stringValue(decoded["code"]), message
}

func normalizeCode(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	var builder strings.Builder
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= '0' && character <= '9' {
			builder.WriteRune(character)
		} else if builder.Len() > 0 && !strings.HasSuffix(builder.String(), "_") {
			builder.WriteByte('_')
		}
	}
	return strings.Trim(builder.String(), "_")
}

func parseOAuthCallback(rawURL, redirectURL, expectedState string) (string, bool, *AuthError) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	parsedRedirect, errRedirect := url.Parse(strings.TrimSpace(redirectURL))
	if err != nil || errRedirect != nil || !sameOAuthEndpoint(parsedURL, parsedRedirect) {
		return "", false, nil
	}
	query := parsedURL.Query()
	state := strings.TrimSpace(query.Get("state"))
	if state == "" || state != expectedState {
		return "", true, newAuthError("invalid_state", LifecycleReauthRequired, 0, false, true, "OAuth state did not match", nil)
	}
	if oauthCode := strings.TrimSpace(query.Get("error")); oauthCode != "" {
		normalizedCode := normalizeCode(oauthCode)
		lifecycleState := LifecycleReauthRequired
		if normalizedCode == "access_denied" || normalizedCode == "interaction_required" {
			lifecycleState = LifecycleInteractionRequired
		}
		return "", true, newAuthError(normalizedCode, lifecycleState, 0, false, true, "OAuth authorization failed", nil)
	}
	code := strings.TrimSpace(query.Get("code"))
	if code == "" {
		return "", false, nil
	}
	return code, true, nil
}

func sameOAuthEndpoint(candidate, expected *url.URL) bool {
	return sameOAuthOrigin(candidate, expected) &&
		normalizeOAuthPath(candidate.Path) == normalizeOAuthPath(expected.Path)
}

func sameOAuthOrigin(candidate, expected *url.URL) bool {
	if candidate == nil || expected == nil || candidate.User != nil || expected.User != nil {
		return false
	}
	candidateScheme := strings.ToLower(strings.TrimSpace(candidate.Scheme))
	expectedScheme := strings.ToLower(strings.TrimSpace(expected.Scheme))
	return (candidateScheme == "http" || candidateScheme == "https") && candidateScheme == expectedScheme &&
		candidate.Hostname() != "" && strings.EqualFold(candidate.Hostname(), expected.Hostname()) &&
		oauthEffectivePort(candidate, candidateScheme) == oauthEffectivePort(expected, expectedScheme)
}

func oauthEffectivePort(parsed *url.URL, scheme string) string {
	if parsed == nil {
		return ""
	}
	if port := parsed.Port(); port != "" {
		return port
	}
	switch scheme {
	case "http":
		return "80"
	case "https":
		return "443"
	default:
		return ""
	}
}

func normalizeOAuthPath(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "/"
	}
	return value
}

func classifyOAuthContinuationURL(rawURL, authBaseURL string) *AuthError {
	if authError := validateOAuthContinuationOrigin(rawURL, authBaseURL); authError != nil {
		return authError
	}
	parsedURL, _ := url.Parse(strings.TrimSpace(rawURL))
	return classifyPageType(parsedURL.Path)
}

func validateOAuthContinuationOrigin(rawURL, authBaseURL string) *AuthError {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	parsedAuthBase, errBase := url.Parse(strings.TrimSpace(authBaseURL))
	if err != nil || errBase != nil || !sameOAuthOrigin(parsedURL, parsedAuthBase) {
		return newAuthError("oauth_redirect_untrusted", LifecycleInteractionRequired, 0, false, true, "OAuth continuation left the trusted authentication origin", nil)
	}
	return nil
}

func responseRequestURL(response *fhttp.Response) string {
	if response == nil || response.Request == nil || response.Request.URL == nil {
		return ""
	}
	return response.Request.URL.String()
}

func classifyAuthorizeNavigation(rawURL string) (bool, *AuthError) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsedURL.Path == "" {
		authError := authorizationCompletionError("authorize", 0, "authorize request did not reach a recognized login page")
		authError.Cause = err
		return false, authError
	}
	path := strings.ToLower(strings.TrimRight(parsedURL.Path, "/"))
	switch path {
	case "/log-in/password":
		return false, nil
	case "/log-in", "/sign-in", "/log-in-or-create-account":
		return true, nil
	}
	if authError := classifyPageType(path); authError != nil {
		return false, authError
	}
	return false, authorizationCompletionError("authorize", 0, "authorize request requires user interaction")
}

func authorizationCompletionError(stage string, status int, message string) *AuthError {
	authError := newAuthError("authorization_completion_required", LifecycleInteractionRequired, status, false, true, message, nil)
	authError.FailureStage = strings.TrimSpace(stage)
	return authError
}

func resolveURL(baseURL, reference string) string {
	parsedReference, err := url.Parse(strings.TrimSpace(reference))
	if err != nil {
		return strings.TrimSpace(reference)
	}
	if parsedReference.IsAbs() {
		return parsedReference.String()
	}
	parsedBase, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return strings.TrimSpace(reference)
	}
	return parsedBase.ResolveReference(parsedReference).String()
}

func redirectOrigin(rawURL string) string {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		return "https://platform.openai.com"
	}
	return parsedURL.Scheme + "://" + parsedURL.Host
}

func JWTExpiry(token string) (time.Time, bool) {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) < 2 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		ExpiresAt json.Number `json:"exp"`
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&claims); err != nil {
		return time.Time{}, false
	}
	expiresAt, err := claims.ExpiresAt.Int64()
	if err != nil || expiresAt <= 0 {
		return time.Time{}, false
	}
	return time.Unix(expiresAt, 0).UTC(), true
}

// PopulateCredentialIdentity fills non-secret account metadata from available
// JWTs without replacing values already returned by an authenticated endpoint.
func PopulateCredentialIdentity(credential *Credential) {
	if credential == nil {
		return
	}
	for _, token := range []string{credential.AccessToken, credential.IDToken} {
		claims := jwtClaims(token)
		if len(claims) == 0 {
			continue
		}
		authClaims, _ := claims["https://api.openai.com/auth"].(map[string]any)
		if credential.Email == "" {
			credential.Email = strings.TrimSpace(stringValue(claims["email"]))
		}
		if credential.AccountID == "" {
			credential.AccountID = firstStringValue(authClaims, "chatgpt_account_id", "account_id")
			if credential.AccountID == "" {
				credential.AccountID = firstStringValue(claims, "chatgpt_account_id", "account_id")
			}
		}
		if credential.UserID == "" {
			credential.UserID = firstStringValue(authClaims, "chatgpt_user_id", "user_id")
			if credential.UserID == "" {
				credential.UserID = firstStringValue(claims, "chatgpt_user_id", "user_id")
			}
		}
		if credential.PlanType == "" {
			credential.PlanType = firstStringValue(authClaims, "chatgpt_plan_type", "plan_type")
		}
	}
}

func jwtClaims(token string) map[string]any {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) < 2 {
		return nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil
	}
	var claims map[string]any
	if err = json.Unmarshal(payload, &claims); err != nil {
		return nil
	}
	return claims
}

func firstStringValue(values map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(stringValue(values[key])); value != "" {
			return value
		}
	}
	return ""
}

func tokenExpiryString(tokens ...string) string {
	for _, token := range tokens {
		if expiresAt, ok := JWTExpiry(token); ok {
			return expiresAt.Format(time.RFC3339)
		}
	}
	return ""
}
