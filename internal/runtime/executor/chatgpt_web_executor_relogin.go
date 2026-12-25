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
	latest, ok := e.manager.GetByID(expected.ID)
	if !ok || chatGPTWebReloginGenerationKey(latest) != chatGPTWebReloginGenerationKey(expected) {
		return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
	}
	background, releaseSlot, ready := e.acquireReloginExecution(ctx, expected, flight)
	if !ready {
		if errContext := ctx.Err(); errContext != nil {
			return nil, false, errContext
		}
		latest, _ = e.manager.GetByID(expected.ID)
		return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
	}
	if releaseSlot != nil {
		defer releaseSlot()
	}
	if background {
		if !e.backgroundReloginPending(expected) {
			latest, _ = e.manager.GetByID(expected.ID)
			return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
		}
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
		Credential:                  credential,
		ProxyURL:                    chatGPTWebProxyURLForTarget(resolved, chatgptwebauth.AuthBaseURL, runtimeCfg),
		LoginProxy:                  loginProxy,
		LoginProxyResolved:          true,
		Relogin:                     true,
		RetryInvalidPasskeyResponse: chatGPTWebInvalidPasskeyResponseAsDeadEnabled(runtimeCfg),
		PersistWebAuthn: func(persistCtx context.Context, updated chatgptwebauth.WebAuthnCredential) (chatgptwebauth.WebAuthnCredential, error) {
			return e.persistWebAuthnReloginState(persistCtx, expected, updated)
		},
		PersistAdvancedAccountSecurity: func(persistCtx context.Context, updated chatgptwebauth.AdvancedAccountSecurityCredential) (chatgptwebauth.AdvancedAccountSecurityCredential, error) {
			return e.persistAdvancedAccountSecurityReloginState(persistCtx, expected, updated)
		},
	}, runtimeCfg)
	if errContext := ctx.Err(); errContext != nil {
		if latest, ok := e.manager.GetByID(expected.ID); ok &&
			chatGPTWebReloginGenerationKey(latest) != chatGPTWebReloginGenerationKey(expected) {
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
		latest, _ = e.manager.GetByID(expected.ID)
		return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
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
	result.RecordLifecycleFailure(errLogin)
	updated := applyChatGPTWebCredential(expected, result)
	updateCtx := ctx
	if result.LifecycleState == chatgptwebauth.LifecycleDead &&
		strings.EqualFold(strings.TrimSpace(result.LifecycleReason), "invalid_passkey_response") {
		clearChatGPTWebUnauthorizedCooldown(updated, e.currentTime())
		// The dead lifecycle supersedes stale unauthorized cooldowns. Preserve
		// the explicitly cleared runtime state instead of carrying it forward
		// again from the currently installed credential during the update.
		updateCtx = cliproxyauth.WithSkipStateCarryForward(updateCtx)
	}
	if errLogin != nil {
		updated.LastError = cliproxyauth.NewProviderError(updated, errLogin)
	} else {
		updated.LastError = nil
	}
	installed, current, errUpdate := e.manager.UpdateChatGPTWebReloginIfCurrent(
		updateCtx,
		expected,
		updated,
	)
	if errUpdate != nil {
		if latest, ok := e.manager.GetByID(expected.ID); ok && chatGPTWebReloginGenerationKey(latest) != chatGPTWebReloginGenerationKey(expected) {
			return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
		}
		return nil, false, errUpdate
	}
	if !current {
		latest, _ := e.manager.GetByID(expected.ID)
		return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
	}
	if errLogin != nil {
		return cloneChatGPTWebAuth(installed), true, errLogin
	}
	return cloneChatGPTWebAuth(installed), true, nil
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

func (e *ChatGPTWebExecutor) persistWebAuthnReloginState(
	ctx context.Context,
	expected *cliproxyauth.Auth,
	updated chatgptwebauth.WebAuthnCredential,
) (chatgptwebauth.WebAuthnCredential, error) {
	if e == nil || e.manager == nil || expected == nil {
		return chatgptwebauth.WebAuthnCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	if errValidate := chatgptwebauth.ValidateWebAuthnCredential(&updated); errValidate != nil {
		return chatgptwebauth.WebAuthnCredential{}, errValidate
	}
	var mutationErr error
	installed, current, errMutate := e.manager.MutateRuntimeMetadataIfCurrent(ctx, expected, func(candidate *cliproxyauth.Auth) {
		if mutationErr != nil || candidate == nil {
			return
		}
		credential, errParse := chatgptwebauth.ParseCredential(candidate.Metadata)
		if errParse != nil || credential.WebAuthn == nil ||
			!chatgptwebauth.WebAuthnAuthenticatorMatches(credential.WebAuthn, &updated) {
			mutationErr = chatgptwebauth.ErrCredentialSuperseded
			return
		}
		currentCount := credential.WebAuthn.SignCount
		if updated.SignCount < currentCount || updated.SignCount-currentCount > 1 {
			mutationErr = errors.New("chatgpt web Passkey signature counter is not monotonic")
			return
		}
		if chatgptwebauth.CompareWebAuthnLastUsedAt(updated.LastUsedAt, credential.WebAuthn.LastUsedAt) < 0 {
			mutationErr = errors.New("chatgpt web Passkey last-used timestamp moved backwards")
			return
		}
		webAuthn := updated
		webAuthn.Transports = append([]string(nil), updated.Transports...)
		credential.WebAuthn = &webAuthn
		credential.ApplyToMetadata(candidate.Metadata)
	})
	if errMutate != nil {
		return chatgptwebauth.WebAuthnCredential{}, errMutate
	}
	if !current || mutationErr != nil {
		if mutationErr != nil {
			return chatgptwebauth.WebAuthnCredential{}, mutationErr
		}
		return chatgptwebauth.WebAuthnCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	persisted, errParse := chatgptwebauth.ParseCredential(installed.Metadata)
	if errParse != nil || persisted.WebAuthn == nil ||
		!chatgptwebauth.WebAuthnAuthenticatorMatches(persisted.WebAuthn, &updated) ||
		persisted.WebAuthn.SignCount != updated.SignCount {
		return chatgptwebauth.WebAuthnCredential{}, errors.New("persisted chatgpt web Passkey state is invalid")
	}
	result := *persisted.WebAuthn
	result.Transports = append([]string(nil), persisted.WebAuthn.Transports...)
	return result, nil
}

func (e *ChatGPTWebExecutor) persistAdvancedAccountSecurityReloginState(
	ctx context.Context,
	expected *cliproxyauth.Auth,
	updated chatgptwebauth.AdvancedAccountSecurityCredential,
) (chatgptwebauth.AdvancedAccountSecurityCredential, error) {
	if e == nil || e.manager == nil || expected == nil {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	if errValidate := chatgptwebauth.ValidateAdvancedAccountSecurityCredential(&updated); errValidate != nil {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, errValidate
	}
	var mutationErr error
	installed, current, errMutate := e.manager.MutateRuntimeMetadataIfCurrent(ctx, expected, func(candidate *cliproxyauth.Auth) {
		if mutationErr != nil || candidate == nil {
			return
		}
		credential, errParse := chatgptwebauth.ParseCredential(candidate.Metadata)
		if errParse != nil || credential.AdvancedAccountSecurity == nil ||
			!chatgptwebauth.AdvancedAccountSecurityMaterialMatches(credential.AdvancedAccountSecurity, &updated) {
			mutationErr = chatgptwebauth.ErrCredentialSuperseded
			return
		}

		var incremented uint64
		for index := range updated.Passkeys {
			currentKey := &credential.AdvancedAccountSecurity.Passkeys[index].Credential
			updatedKey := &updated.Passkeys[index].Credential
			if updatedKey.SignCount < currentKey.SignCount || updatedKey.SignCount-currentKey.SignCount > 1 {
				mutationErr = errors.New("chatgpt web advanced security Passkey signature counter is not monotonic")
				return
			}
			incremented += uint64(updatedKey.SignCount - currentKey.SignCount)
			if chatgptwebauth.CompareWebAuthnLastUsedAt(updatedKey.LastUsedAt, currentKey.LastUsedAt) < 0 {
				mutationErr = errors.New("chatgpt web advanced security Passkey last-used timestamp moved backwards")
				return
			}
		}
		if incremented > 1 {
			mutationErr = errors.New("chatgpt web advanced security updated multiple Passkey counters")
			return
		}

		credential.AdvancedAccountSecurity = chatgptwebauth.CloneAdvancedAccountSecurityCredential(&updated)
		credential.ApplyToMetadata(candidate.Metadata)
	})
	if errMutate != nil {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, errMutate
	}
	if !current || mutationErr != nil {
		if mutationErr != nil {
			return chatgptwebauth.AdvancedAccountSecurityCredential{}, mutationErr
		}
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	persisted, errParse := chatgptwebauth.ParseCredential(installed.Metadata)
	if errParse != nil || persisted.AdvancedAccountSecurity == nil ||
		!chatgptwebauth.AdvancedAccountSecurityMaterialMatches(persisted.AdvancedAccountSecurity, &updated) {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, errors.New("persisted chatgpt web advanced security state is invalid")
	}
	for index := range updated.Passkeys {
		persistedKey := &persisted.AdvancedAccountSecurity.Passkeys[index].Credential
		updatedKey := &updated.Passkeys[index].Credential
		if persistedKey.SignCount != updatedKey.SignCount || persistedKey.LastUsedAt != updatedKey.LastUsedAt {
			return chatgptwebauth.AdvancedAccountSecurityCredential{}, errors.New("persisted chatgpt web advanced security authenticator state is invalid")
		}
	}
	return *chatgptwebauth.CloneAdvancedAccountSecurityCredential(persisted.AdvancedAccountSecurity), nil
}
