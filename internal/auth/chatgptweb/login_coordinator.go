package chatgptweb

import (
	"context"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb/loginflow"
	log "github.com/sirupsen/logrus"
)

type loginCoordinator struct {
	sessions loginSessionSource
	accounts *credentialLifecycle
	browser  loginBrowser
	limits   loginflow.Limits
	passkeys passkeyLogin
	oauth    oauthLogin
}

type loginRun struct {
	sessions loginSessionSource
	plan     loginflow.Plan
	selector *loginProxySelector
	region   browserRegionFlow
}

func (input LoginInput) pendingState() LifecycleState {
	if input.Relogin {
		return LifecycleReloginPending
	}
	return LifecycleLoginPending
}

func (c *loginCoordinator) plan(input LoginInput) loginflow.Plan {
	method := input.plannedMethod()
	if p := input.LoginProxy; p.Enabled {
		return c.limits.Plan(method, p.AcquisitionTimeout, p.FlowAttempts)
	}
	return c.limits.Plan(method, 0, 1)
}

func (c *loginCoordinator) run(ctx context.Context, input LoginInput) (*Credential, error) {
	loginProxy := input.LoginProxy
	plan := c.plan(input)

	selector, errSelector := newLoginProxySelector(loginProxy, c.browser.random)
	if errSelector != nil {
		credential := c.accounts.loginCredential(input)
		pendingState := input.pendingState()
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
		c.accounts.applyFailure(credential, authError, input.Relogin)
		return credential, authError
	}

	run := loginRun{plan: plan, selector: selector, sessions: c.sessions, region: browserRegionFlow{resolve: c.browser.resolve}}
	if input.NewLoginSession != nil {
		run.sessions.create = input.NewLoginSession
	}
	acquisitionContext, cancel := withAcquisitionTimeout(ctx, plan.Timeout)
	defer cancel()
	var (
		credential *Credential
		errLogin   error
	)
	for flowAttempt := 1; flowAttempt <= plan.Attempts; flowAttempt++ {
		credential, errLogin = c.loginOnce(acquisitionContext, input, &run)
		if errLogin == nil {
			return credential, nil
		}
		if credential != nil {
			input.Credential = credential
		}
		authError := ensureAuthError(errLogin, LifecycleLoginPending)
		authError.Attempts = flowAttempt
		if IsLoginInfrastructureError(authError) {
			// Discard the in-progress copy. Its pending state is local to
			// the attempt and must never be persisted for a compute failure.
			return nil, authError
		}
		if authError.FailureStage == "" {
			authError.FailureStage = loginFailureStage(authError.Code)
		}
		errLogin = authError
		retryFreshFlow := authError.Retryable || shouldRetryInvalidPasskeyResponse(input.RetryInvalidPasskeyResponse, authError)
		if !retryFreshFlow || flowAttempt >= plan.Attempts || acquisitionContext.Err() != nil {
			return credential, errLogin
		}
		log.WithFields(log.Fields{
			"stage":        authError.FailureStage,
			"flow_attempt": flowAttempt,
			"flow_total":   plan.Attempts,
		}).Warn("chatgpt web login flow failed; starting a fresh flow")
		if errDelay := waitLoginRetry(acquisitionContext, loginProxy.RetryDelay, flowAttempt); errDelay != nil {
			timeoutError := networkAuthError("authentication_network_error", authError.State, errDelay)
			timeoutError.Attempts = flowAttempt
			timeoutError.FailureStage = authError.FailureStage
			c.accounts.applyFailure(credential, timeoutError, input.Relogin)
			return credential, timeoutError
		}
	}
	return credential, errLogin
}

func shouldRetryInvalidPasskeyResponse(enabled bool, authError *AuthError) bool {
	return enabled && authError != nil &&
		authError.StatusCode == http.StatusBadRequest && authError.Terminal && !authError.Retryable &&
		authError.FailureStage == "passkey_verify" && authError.DiagnosticCode == "invalid_passkey_response"
}

func (c *loginCoordinator) loginOnce(ctx context.Context, input LoginInput, run *loginRun) (*Credential, error) {
	credential := c.accounts.loginCredential(input)
	pending := input.pendingState()
	c.accounts.updateLifecycle(credential, pending, "")
	method, failure := selectLoginMethod(credential, input.AllowAutoAPI798)
	if failure != nil {
		return c.accounts.loginFailure(credential, input.Relogin, failure)
	}
	if err := ctx.Err(); err != nil {
		return c.accounts.loginFailure(credential, input.Relogin, networkAuthError("authentication_network_error", pending, err))
	}
	if err := EnsureCredentialRuntimeIDsForURL(credential, c.browser.random, c.browser.authURL); err != nil {
		return c.accounts.loginFailure(credential, input.Relogin, newAuthError("random_generation_failed", pending, 0, false, true, "initialize browser identity", err))
	}
	client, err := run.open(ctx, credential, method, input.ProxyURL)
	if err != nil {
		return c.accounts.loginFailure(credential, input.Relogin, newAuthError("client_initialization_failed", pending, 0, true, false, "initialize browser client", err))
	}
	defer client.CloseIdleConnections()
	defer client.CloseActiveAcquisitionConnections()
	if err := run.region.prepare(ctx, client); err != nil {
		return credential, err
	}
	if err := ctx.Err(); err != nil {
		return c.accounts.loginFailure(credential, input.Relogin, networkAuthError("authentication_network_error", pending, err))
	}
	if failure := c.browser.setDeviceCookies(client, strings.TrimSpace(credential.DeviceID), method, pending); failure != nil {
		return c.accounts.loginFailure(credential, input.Relogin, failure)
	}
	switch method {
	case LoginMethodAdvancedSecurityPasskey, LoginMethodPasskey:
		callbacks := passkeyCallbacks{sessions: &run.sessions, relogin: input.Relogin, persistWebAuthn: input.PersistWebAuthn, persistAdvanced: input.PersistAdvancedAccountSecurity}
		if method == LoginMethodAdvancedSecurityPasskey {
			return c.passkeys.loginWithAdvancedSecurityPasskey(ctx, client, credential, callbacks, pending)
		}
		return c.passkeys.loginWithPasskey(ctx, client, credential, callbacks, pending)
	default:
		return c.oauth.run(ctx, client, credential, method, pending, input.Relogin, &run.sessions)
	}
}

func selectLoginMethod(credential *Credential, allowAuto bool) (LoginMethod, *AuthError) {
	if credential.Email == "" {
		authError := newAuthError("missing_credentials", LifecycleReauthRequired, 0, false, true, "email is required", nil)
		return "", authError
	}
	loginMethod, errResolve := ResolveLoginMethod(credential, allowAuto)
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
		return "", authError
	}

	return loginMethod, nil
}
