package executor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (e *ChatGPTWebExecutor) reloginCurrent(ctx context.Context, expected *cliproxyauth.Auth, flight *chatGPTWebReloginFlight) (*cliproxyauth.Auth, bool, error) {
	if e == nil || e.manager == nil || e.authService == nil || expected == nil {
		return nil, false, errors.New("chatgpt web re-login is unavailable")
	}
	var email string
	if expected.Metadata != nil {
		email, _ = expected.Metadata["email"].(string)
	}
	if strings.TrimSpace(email) == "" {
		email = "auth:" + expected.ID
	}
	operationCtx, releaseOperation, errOperation := e.BeginLoginOperation(ctx, email)
	if errOperation != nil {
		return nil, false, errOperation
	}
	defer releaseOperation()
	ctx = operationCtx
	commit := webReloginCommit{directory: e.manager, expected: expected, key: flight.key}
	if latest, ok := commit.current(); !ok {
		return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
	}
	background, releaseSlot, ready := e.relogins.acquire(ctx, flight, func() bool { return e.backgroundReloginPending(expected) })
	if !ready {
		if errContext := ctx.Err(); errContext != nil {
			return nil, false, errContext
		}
		return commit.superseded()
	}
	if releaseSlot != nil {
		defer releaseSlot()
	}
	if background && !e.backgroundReloginPending(expected) {
		return commit.superseded()
	}
	runtimeCfg := e.configSnapshot()
	loginProxy := chatGPTWebLoginProxySnapshot(runtimeCfg)
	allowAutoAPI798 := runtimeCfg != nil && runtimeCfg.ChatGPTWeb.API798AutoLoginEnabled
	acquisitionTimeout := e.reloginAcquisitionTimeout(expected, loginProxy, allowAutoAPI798)
	acquisitionCtx, cancelAcquisition := context.WithTimeoutCause(ctx, acquisitionTimeout, errChatGPTWebReloginAcquisitionLimit)
	defer cancelAcquisition()
	ctx = acquisitionCtx

	loginProxyEnabled := loginProxy.Enabled
	resolved := expected
	if !loginProxyEnabled {
		releaseProxyBinding := e.manager.HoldProxyBinding(expected.ID)
		defer releaseProxyBinding()
		var errResolve error
		resolved, errResolve = e.manager.ResolveProxyAuth(ctx, expected)
		if errResolve != nil {
			return nil, false, errResolve
		}
	}
	credential, errCredential := chatgptwebauth.ParseCredential(resolved.Metadata)
	if errCredential != nil {
		return nil, false, fmt.Errorf("parse chatgpt web credential: %w", errCredential)
	}
	if runtimeCfg != nil {
		copyCfg := *runtimeCfg
		policy, errPolicy := config.ApplyWebRegionOverride(runtimeCfg.ChatGPTWeb, resolved.Metadata[config.WebRegionMetadataKey])
		if errPolicy != nil {
			return nil, false, errPolicy
		}
		copyCfg.ChatGPTWeb = policy
		runtimeCfg = &copyCfg
	}
	result, errLogin := e.loginWithRuntimeSnapshot(ctx, chatgptwebauth.LoginInput{
		Credential:                     credential,
		ProxyURL:                       chatGPTWebProxyURLForTarget(resolved, chatgptwebauth.AuthBaseURL, runtimeCfg),
		LoginProxy:                     loginProxy,
		LoginProxyResolved:             true,
		Relogin:                        true,
		RetryInvalidPasskeyResponse:    chatGPTWebInvalidPasskeyResponseAsDeadEnabled(runtimeCfg),
		PersistWebAuthn:                commit.persistWebAuthn,
		PersistAdvancedAccountSecurity: commit.persistAdvancedAccountSecurity,
	}, runtimeCfg)
	if errContext := ctx.Err(); errContext != nil {
		if latest, ok := commit.current(); latest != nil && !ok {
			return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
		}
		if !errors.Is(context.Cause(ctx), errChatGPTWebReloginAcquisitionLimit) {
			return nil, false, errContext
		}
		if errLogin == nil {
			if result == nil {
				return nil, false, errContext
			}
			ctx = context.WithoutCancel(ctx)
		} else {
			if _, ok := chatgptwebauth.AsAuthError(errLogin); !ok {
				return nil, false, errContext
			}
			if chatgptwebauth.IsRetryable(errLogin) || result == nil {
				return nil, false, errLogin
			}
			ctx = context.WithoutCancel(ctx)
		}
	}
	if errors.Is(errLogin, chatgptwebauth.ErrCredentialSuperseded) {
		return commit.superseded()
	}
	if chatgptwebauth.IsLoginInfrastructureError(errLogin) {
		return nil, false, errLogin
	}
	if errLogin != nil && chatgptwebauth.IsRetryable(errLogin) &&
		chatGPTWebErrorCode(errLogin) != "passkey_state_persist_failed" {
		if !loginProxyEnabled {
			errLogin = e.manager.ReportProxyFailure(ctx, resolved, errLogin)
		}
		// A transient login result must not replace the pending generation: doing
		// so invalidates its queued retry and loses the attempt budget.
		return nil, false, errLogin
	}
	if result == nil {
		return nil, false, firstNonNilError(errLogin, errors.New("chatgpt web re-login returned no credential"))
	}
	if errLogin != nil {
		result, errLogin = promoteExhaustedInvalidPasskeyResponse(
			chatGPTWebInvalidPasskeyResponseAsDeadEnabled(runtimeCfg),
			expected,
			result,
			errLogin,
			loginProxy,
			e.currentTime(),
		)
	}
	return commit.install(ctx, result, errLogin, e.currentTime())
}

func promoteExhaustedInvalidPasskeyResponse(
	enabled bool,
	expected *cliproxyauth.Auth,
	credential *chatgptwebauth.Credential,
	errLogin error,
	loginProxy chatgptwebauth.LoginProxyConfig,
	now time.Time,
) (*chatgptwebauth.Credential, error) {
	if !enabled || expected == nil || credential == nil {
		return credential, errLogin
	}
	authError, ok := chatgptwebauth.AsAuthError(errLogin)
	if !ok || authError.StatusCode != http.StatusBadRequest || authError.Retryable || !authError.Terminal ||
		authError.FailureStage != "passkey_verify" || authError.DiagnosticCode != "invalid_passkey_response" {
		return credential, errLogin
	}
	requiredAttempts := 1
	if loginProxy.Enabled {
		requiredAttempts = max(1, loginProxy.FlowAttempts)
	}
	if authError.Attempts < requiredAttempts || !chatGPTWebPasskeyRecoveryExhausted(expected, credential) {
		return credential, errLogin
	}

	promotedCredential := credential.Clone()
	promotedCredential.LifecycleState = chatgptwebauth.LifecycleDead
	promotedCredential.LifecycleReason = "invalid_passkey_response"
	promotedCredential.LifecycleUpdatedAt = now.UTC().Format(time.RFC3339)
	promotedError := *authError
	promotedError.State = chatgptwebauth.LifecycleDead
	promotedError.LifecycleState = chatgptwebauth.LifecycleDead
	promotedError.Retryable = false
	promotedError.Terminal = true
	return promotedCredential, &promotedError
}

func chatGPTWebPasskeyRecoveryExhausted(expected *cliproxyauth.Auth, credential *chatgptwebauth.Credential) bool {
	if expected == nil || credential == nil || credential.WebAuthn == nil ||
		chatgptwebauth.ValidateWebAuthnCredential(credential.WebAuthn) != nil {
		return false
	}
	if strings.TrimSpace(credential.Password) != "" || strings.TrimSpace(credential.TOTPSecret) != "" ||
		strings.TrimSpace(credential.SourceAuthID) != "" || strings.TrimSpace(credential.SourceCredentialUID) != "" {
		return false
	}
	if !chatGPTWebInvalidAccessTokenEvidence(expected) {
		return false
	}
	reason := chatGPTWebLifecycleReason(expected)
	switch expected.LifecycleState() {
	case cliproxyauth.LifecycleStateReloginPending:
		return chatGPTWebRefreshRecoveryExhausted(credential, reason)
	case cliproxyauth.LifecycleStateReauthRequired:
		return (reason == "passkey_verification_failed" || reason == "invalid_passkey_response" || reason == "auto_relogin_exhausted") &&
			strings.TrimSpace(credential.RefreshToken) == "" && !chatgptwebauth.HasSessionCookie(credential.Cookies)
	default:
		return false
	}
}

func chatGPTWebRefreshRecoveryExhausted(credential *chatgptwebauth.Credential, reason string) bool {
	if credential == nil {
		return false
	}
	hasRefreshToken := strings.TrimSpace(credential.RefreshToken) != ""
	hasSessionCookie := chatgptwebauth.HasSessionCookie(credential.Cookies)
	if hasRefreshToken && (credential.RefreshStrategy != chatgptwebauth.RefreshStrategyWebOAuthRT || reason != "invalid_grant") {
		return false
	}
	if hasSessionCookie && reason != "session_expired" && reason != "access_token_missing" {
		return false
	}
	// A single lifecycle reason cannot prove that both independent recovery
	// materials were rejected. Keep the credential for manual inspection.
	return !hasRefreshToken || !hasSessionCookie
}

func chatGPTWebInvalidAccessTokenEvidence(auth *cliproxyauth.Auth) bool {
	if auth == nil {
		return false
	}
	switch chatGPTWebLifecycleReason(auth) {
	case "access_token_missing", "invalid_grant", "session_expired", "token_invalid", "token_invalidated", "token_only_expired", "unauthorized":
		return true
	}
	if chatGPTWebUnauthorizedProviderError(auth.LastError) {
		return true
	}
	for _, state := range auth.ModelStates {
		if state != nil && chatGPTWebUnauthorizedProviderError(state.LastError) {
			return true
		}
	}
	return false
}

func chatGPTWebLifecycleReason(auth *cliproxyauth.Auth) string {
	if auth == nil || auth.Metadata == nil {
		return ""
	}
	reason, _ := auth.Metadata["lifecycle_reason"].(string)
	return strings.ToLower(strings.TrimSpace(reason))
}

func chatGPTWebUnauthorizedProviderError(err *cliproxyauth.Error) bool {
	return err != nil && (err.StatusCode() == http.StatusUnauthorized ||
		strings.EqualFold(strings.TrimSpace(err.Code), "unauthorized") ||
		strings.EqualFold(strings.TrimSpace(err.Code), "token_invalid") ||
		strings.EqualFold(strings.TrimSpace(err.Code), "token_invalidated"))
}

func clearChatGPTWebUnauthorizedCooldown(auth *cliproxyauth.Auth, now time.Time) {
	if auth == nil {
		return
	}
	if chatGPTWebUnauthorizedProviderError(auth.LastError) || auth.CooldownScope == "auth" {
		auth.Unavailable = false
		auth.NextRetryAfter = time.Time{}
		auth.CooldownScope = ""
	}
	for _, state := range auth.ModelStates {
		if state == nil || !chatGPTWebUnauthorizedProviderError(state.LastError) {
			continue
		}
		state.Status = cliproxyauth.StatusActive
		state.StatusMessage = ""
		state.Unavailable = false
		state.NextRetryAfter = time.Time{}
		state.LastError = nil
		state.UpdatedAt = now
	}
}
