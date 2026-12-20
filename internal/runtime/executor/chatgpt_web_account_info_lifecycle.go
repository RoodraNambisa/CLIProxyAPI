package executor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// ValidateUnauthorizedRequestRefresh proves that a refreshed credential is
// accepted by the authenticated account endpoint before routing can use it
// again.
func (e *ChatGPTWebExecutor) ValidateUnauthorizedRequestRefresh(
	ctx context.Context,
	_ string,
	previous *cliproxyauth.Auth,
	refreshed *cliproxyauth.Auth,
) (*cliproxyauth.Auth, error) {
	if e == nil || refreshed == nil {
		return nil, newChatGPTWebCredentialUnavailableError(
			newChatGPTWebUnauthorizedRefreshValidationError(
				errors.New("chatgpt web request refresh returned no credential"),
				cliproxyauth.ChatGPTWebRequestRefreshOutcomeProbeTransient,
			),
			false,
		)
	}
	_, errCredential := chatgptwebauth.ParseCredential(refreshed.Metadata)
	if errCredential != nil {
		return nil, newChatGPTWebCredentialUnavailableError(
			newChatGPTWebUnauthorizedRefreshValidationError(
				errCredential,
				cliproxyauth.ChatGPTWebRequestRefreshOutcomeProbeTransient,
			),
			false,
		)
	}
	verified, errProbe := e.probeChatGPTWebUnauthorizedRefresh(ctx, previous, refreshed)
	if errProbe == nil {
		return verified, nil
	}
	if lifecycle := chatGPTWebLifecycleError(errProbe); lifecycle != nil && lifecycle.State == chatgptwebauth.LifecycleDead {
		return e.chatGPTWebUnauthorizedRefreshLifecycleResult(
			refreshed,
			lifecycle.Code,
			cliproxyauth.ChatGPTWebRequestRefreshOutcomeProbeUnauthorized,
			statusCodeFromError(errProbe),
		)
	}
	code, retryable := classifyChatGPTWebAccountInfoError(errProbe)
	switch code {
	case "unauthorized", "forbidden":
		return e.chatGPTWebUnauthorizedRefreshLifecycleResult(
			refreshed,
			"session_expired",
			cliproxyauth.ChatGPTWebRequestRefreshOutcomeProbeUnauthorized,
			statusCodeFromError(errProbe),
		)
	case "account_unverified", "interaction_required", "identity_mismatch":
		return e.chatGPTWebUnauthorizedRefreshInteractionResult(refreshed, code, errProbe)
	case "cloudflare_challenge", "network_error", "upstream_unavailable", "rate_limited":
		retryable = true
	}
	if retryable || errors.Is(errProbe, context.Canceled) || errors.Is(errProbe, context.DeadlineExceeded) {
		return e.chatGPTWebUnauthorizedRefreshTransientResult(refreshed, errProbe)
	}
	return e.chatGPTWebUnauthorizedRefreshInteractionResult(refreshed, "interaction_required", errProbe)
}

func (e *ChatGPTWebExecutor) probeChatGPTWebUnauthorizedRefresh(
	ctx context.Context,
	previous *cliproxyauth.Auth,
	refreshed *cliproxyauth.Auth,
) (*cliproxyauth.Auth, error) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	resolved := refreshed
	if e.manager != nil {
		var errResolve error
		resolved, errResolve = e.manager.ResolveProxyAuth(ctx, refreshed)
		if errResolve != nil {
			return nil, errResolve
		}
	}
	client, credential, errClient := e.newRuntimeClientWithTLSOptions(resolved, true, e.chatGPTWebTLSOptions(ctx))
	if errClient != nil {
		return nil, errClient
	}
	defer client.CloseIdleConnections()
	stopCancellation := context.AfterFunc(ctx, client.CloseActiveAcquisitionConnections)
	defer stopCancellation()

	path := chatgptwebauth.AccountCheckPath
	queryPath := fmt.Sprintf("%s?timezone_offset_min=%d", path, e.chatGPTWebTimezoneForClient(client).OffsetMinutes)
	headers := e.chatGPTWebHeaders(credential, path, map[string]string{
		"chatgpt-account-id": strings.TrimSpace(credential.AccountID),
	})
	e.recordChatGPTWebRequest(ctx, credential, http.MethodGet, queryPath, headers, nil)
	response, errRequest := client.DoSameOriginRedirectStream(
		ctx,
		http.MethodGet,
		e.chatGPTWebBaseURL()+queryPath,
		headers,
		chatGPTWebAccountInfoMaxRedirects,
	)
	if errRequest != nil {
		return nil, errRequest
	}
	payload, errRead := readChatGPTWebResponseBody(response, chatGPTWebAccountInfoMaxBodyBytes)
	if errRead != nil {
		return nil, errRead
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return nil, newChatGPTWebStatusError(response.StatusCode, path, payload, response.Header)
	}
	preferredAccountID := strings.TrimSpace(credential.AccountID)
	profile, errParse := chatgptwebauth.ParseAccountProfileForAccount(payload, preferredAccountID)
	if errParse != nil {
		return nil, errParse
	}
	if previous != nil {
		previousCredential, errPrevious := chatgptwebauth.ParseCredential(previous.Metadata)
		if errPrevious == nil {
			previousAccountID := strings.TrimSpace(previousCredential.AccountID)
			if previousAccountID != "" && profile.AccountID != previousAccountID {
				return nil, chatgptwebauth.ErrAccountProfileIdentityMismatch
			}
		}
	}
	credential.AccountID = profile.AccountID
	credential.Cookies = client.ExportCookies()
	credential.Persona = client.Persona()
	verified := applyChatGPTWebCredential(refreshed, credential)
	if previous != nil && cliproxyauth.ChatGPTWebCredentialRefreshIdentityChanged(previous, verified) {
		return nil, chatgptwebauth.ErrAccountProfileIdentityMismatch
	}
	return verified, nil
}

func chatGPTWebLifecycleError(err error) *chatgptwebauth.AuthError {
	var provider interface {
		ChatGPTWebLifecycleError() *chatgptwebauth.AuthError
	}
	if !errors.As(err, &provider) || provider == nil {
		return nil
	}
	return provider.ChatGPTWebLifecycleError()
}

func (e *ChatGPTWebExecutor) chatGPTWebUnauthorizedRefreshLifecycleResult(
	refreshed *cliproxyauth.Auth,
	reason string,
	outcome string,
	status int,
) (*cliproxyauth.Auth, error) {
	credential, errCredential := chatgptwebauth.ParseCredential(refreshed.Metadata)
	if errCredential != nil {
		return nil, newChatGPTWebCredentialUnavailableError(
			newChatGPTWebUnauthorizedRefreshValidationError(errCredential, outcome),
			false,
		)
	}
	state := cliproxyauth.LifecycleStateReauthRequired
	if reason == "account_deleted" || reason == "account_deactivated" {
		state = cliproxyauth.LifecycleStateDead
	} else if e.AutoReloginEnabled() && e.credentialCanRelogin(credential) {
		state = cliproxyauth.LifecycleStateReloginPending
	}
	updated := refreshed.Clone()
	setChatGPTWebLifecycle(updated, state, reason, e.currentTime())
	if status == 0 {
		status = http.StatusUnauthorized
	}
	authError := &chatgptwebauth.AuthError{
		Code:           chatgptwebauth.SafeLifecycleReason(reason),
		State:          chatgptwebauth.LifecycleState(state),
		LifecycleState: chatgptwebauth.LifecycleState(state),
		Status:         status,
		StatusCode:     status,
		Terminal:       true,
		Message:        "refreshed credential did not pass authenticated validation",
	}
	if reason == "token_revoked" {
		authError.Message = "upstream revoked the access token; sign in again"
	}
	return updated, newChatGPTWebCredentialUnavailableError(
		newChatGPTWebUnauthorizedRefreshValidationError(authError, outcome),
		true,
	)
}

func (e *ChatGPTWebExecutor) chatGPTWebUnauthorizedRefreshInteractionResult(
	refreshed *cliproxyauth.Auth,
	reason string,
	cause error,
) (*cliproxyauth.Auth, error) {
	reason = chatgptwebauth.SafeLifecycleReason(reason)
	if reason == "authentication_failed" || reason == "identity_mismatch" {
		reason = "interaction_required"
	}
	updated := refreshed.Clone()
	setChatGPTWebLifecycle(updated, cliproxyauth.LifecycleStateInteractionRequired, reason, e.currentTime())
	authError := &chatgptwebauth.AuthError{
		Code:           reason,
		State:          chatgptwebauth.LifecycleInteractionRequired,
		LifecycleState: chatgptwebauth.LifecycleInteractionRequired,
		Status:         statusCodeFromError(cause),
		StatusCode:     statusCodeFromError(cause),
		Terminal:       true,
		Message:        "refreshed credential identity requires manual review",
		Cause:          cause,
	}
	return updated, newChatGPTWebCredentialUnavailableError(
		newChatGPTWebUnauthorizedRefreshValidationError(
			authError,
			cliproxyauth.ChatGPTWebRequestRefreshOutcomeProbeUnauthorized,
		),
		true,
	)
}

func (e *ChatGPTWebExecutor) chatGPTWebUnauthorizedRefreshTransientResult(
	refreshed *cliproxyauth.Auth,
	cause error,
) (*cliproxyauth.Auth, error) {
	if refreshed == nil {
		return nil, newChatGPTWebCredentialUnavailableError(
			newChatGPTWebUnauthorizedRefreshValidationError(
				cause,
				cliproxyauth.ChatGPTWebRequestRefreshOutcomeProbeTransient,
			),
			false,
		)
	}
	now := e.currentTime()
	retryAt := now.Add(time.Minute)
	updated := refreshed.Clone()
	updated.Status = cliproxyauth.StatusError
	updated.StatusMessage = "authenticated credential validation is temporarily unavailable"
	updated.Unavailable = true
	updated.CooldownScope = "auth"
	updated.NextRetryAfter = retryAt
	updated.NextRefreshAfter = retryAt
	updated.UpdatedAt = now
	updated.LastError = &cliproxyauth.Error{
		Code:       "unauthorized_refresh_probe_transient",
		Message:    "authenticated credential validation is temporarily unavailable",
		Retryable:  true,
		HTTPStatus: http.StatusServiceUnavailable,
	}
	return updated, newChatGPTWebCredentialUnavailableError(
		newChatGPTWebUnauthorizedRefreshValidationError(
			cause,
			cliproxyauth.ChatGPTWebRequestRefreshOutcomeProbeTransient,
		),
		true,
	)
}

type chatGPTWebUnauthorizedRefreshValidationError struct {
	cause   error
	outcome string
}

func newChatGPTWebUnauthorizedRefreshValidationError(cause error, outcome string) *chatGPTWebUnauthorizedRefreshValidationError {
	return &chatGPTWebUnauthorizedRefreshValidationError{cause: cause, outcome: outcome}
}

func (err *chatGPTWebUnauthorizedRefreshValidationError) Error() string {
	if err == nil || err.cause == nil {
		return "chatgpt web request refresh validation failed"
	}
	return err.cause.Error()
}

func (err *chatGPTWebUnauthorizedRefreshValidationError) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.cause
}

func (err *chatGPTWebUnauthorizedRefreshValidationError) ChatGPTWebRequestRefreshOutcome() string {
	if err == nil {
		return ""
	}
	return err.outcome
}

func (e *ChatGPTWebExecutor) markAccountInfoAuthenticationFailure(
	ctx context.Context,
	current *cliproxyauth.Auth,
	profileErr error,
	quotaErr error,
) (*cliproxyauth.Auth, error, error) {
	if e == nil || e.manager == nil || current == nil {
		return current, profileErr, quotaErr
	}
	state := cliproxyauth.LifecycleStateReauthRequired
	recoveryCode := "reauth_required"
	credential, errCredential := chatgptwebauth.ParseCredential(current.Metadata)
	if errCredential == nil && e.AutoReloginEnabled() && e.credentialCanRelogin(credential) {
		state = cliproxyauth.LifecycleStateReloginPending
		recoveryCode = "relogin_pending"
	}
	updated := current.Clone()
	setChatGPTWebLifecycle(updated, state, "session_expired", e.currentTime())
	persistContext := ctx
	cancelPersist := func() {}
	if e.accountInfo != nil {
		persistContext, cancelPersist = e.accountInfo.persistenceContext(ctx)
	}
	defer cancelPersist()
	installed, applied, errUpdate := e.manager.UpdateIfCurrent(persistContext, current, updated)
	if errUpdate != nil {
		log.WithFields(log.Fields{
			"auth_id":    current.ID,
			"error_code": "refresh_persist_backpressure",
		}).WithError(errUpdate).Warn("chatgpt web account-info authentication state could not be persisted")
		return current, profileErr, quotaErr
	}
	if !applied || installed == nil {
		return current, profileErr, quotaErr
	}
	if state == cliproxyauth.LifecycleStateReloginPending {
		e.TriggerBackgroundRelogin(installed)
	}
	authError := &chatgptwebauth.AuthError{
		Code:           recoveryCode,
		State:          chatgptwebauth.LifecycleState(state),
		LifecycleState: chatgptwebauth.LifecycleState(state),
		Status:         http.StatusUnauthorized,
		StatusCode:     http.StatusUnauthorized,
		Terminal:       true,
	}
	if accountInfoUnauthorized(profileErr) {
		profileErr = authError
	}
	if accountInfoUnauthorized(quotaErr) {
		quotaErr = authError
	}
	return installed, profileErr, quotaErr
}

func (e *ChatGPTWebExecutor) markAccountInfoInteractionFailure(
	ctx context.Context,
	current *cliproxyauth.Auth,
	profileErr error,
	quotaErr error,
	reason string,
) (*cliproxyauth.Auth, error, error) {
	if e == nil || e.manager == nil || current == nil {
		return current, profileErr, quotaErr
	}
	reason = chatgptwebauth.SafeQuotaError(reason)
	if reason != "account_unverified" {
		reason = "interaction_required"
	}
	updated := current.Clone()
	setChatGPTWebLifecycle(updated, cliproxyauth.LifecycleStateInteractionRequired, reason, e.currentTime())
	persistContext := ctx
	cancelPersist := func() {}
	if e.accountInfo != nil {
		persistContext, cancelPersist = e.accountInfo.persistenceContext(ctx)
	}
	defer cancelPersist()
	installed, applied, errUpdate := e.manager.UpdateIfCurrent(persistContext, current, updated)
	if errUpdate != nil {
		log.WithFields(log.Fields{
			"auth_id":    current.ID,
			"error_code": "refresh_persist_backpressure",
		}).WithError(errUpdate).Warn("chatgpt web account-info interaction state could not be persisted")
		return current, profileErr, quotaErr
	}
	if !applied || installed == nil {
		return current, profileErr, quotaErr
	}
	authError := &chatgptwebauth.AuthError{
		Code:           reason,
		State:          chatgptwebauth.LifecycleInteractionRequired,
		LifecycleState: chatgptwebauth.LifecycleInteractionRequired,
		Status:         http.StatusForbidden,
		StatusCode:     http.StatusForbidden,
		Terminal:       true,
	}
	if code, _ := classifyChatGPTWebAccountInfoError(profileErr); code == "account_unverified" || code == "interaction_required" {
		profileErr = authError
	}
	if code, _ := classifyChatGPTWebAccountInfoError(quotaErr); code == "account_unverified" || code == "interaction_required" {
		quotaErr = authError
	}
	return installed, profileErr, quotaErr
}

func accountInfoUnauthorized(errs ...error) bool {
	for _, err := range errs {
		var status interface{ StatusCode() int }
		if errors.As(err, &status) && status.StatusCode() == http.StatusUnauthorized {
			return true
		}
	}
	return false
}

func classifyChatGPTWebAccountInfoError(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	var expired *chatgptwebauth.AccessTokenExpiredError
	if errors.As(err, &expired) {
		return "access_token_expired", false
	}
	if authError, ok := chatgptwebauth.AsAuthError(err); ok {
		diagnosticCode := chatgptwebauth.SafeDiagnosticCode(authError.DiagnosticCode)
		if authError.Cloudflare || diagnosticCode == "cloudflare_challenge" {
			return "cloudflare_challenge", true
		}
		if accountInfoUnverifiedCode(authError.Code) || accountInfoUnverifiedCode(diagnosticCode) {
			return "account_unverified", false
		}
		state := authError.LifecycleState
		if state == "" {
			state = authError.State
		}
		switch state {
		case chatgptwebauth.LifecycleInteractionRequired:
			return "interaction_required", false
		case chatgptwebauth.LifecycleReloginPending:
			return "relogin_pending", false
		case chatgptwebauth.LifecycleReauthRequired:
			return "reauth_required", false
		case chatgptwebauth.LifecycleDead:
			return "unauthorized", false
		}
		code := chatgptwebauth.SafeQuotaError(diagnosticCode)
		if code == "" || code == "refresh_failed" {
			code = chatgptwebauth.SafeQuotaError(authError.Code)
		}
		if code == "refresh_failed" && authError.Terminal {
			return "unauthorized", false
		}
		return code, authError.Retryable
	}
	if errors.Is(err, context.Canceled) {
		return "canceled", false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "network_error", true
	}
	var diagnosticProvider interface {
		AuthErrorDiagnostic() *cliproxyauth.ErrorDiagnostic
	}
	if errors.As(err, &diagnosticProvider) {
		if diagnostic := diagnosticProvider.AuthErrorDiagnostic(); diagnostic != nil {
			diagnosticCode := chatgptwebauth.SafeDiagnosticCode(diagnostic.Code)
			switch {
			case diagnosticCode == "cloudflare_challenge":
				return "cloudflare_challenge", true
			case accountInfoUnverifiedCode(diagnosticCode):
				return "account_unverified", false
			}
		}
	}
	var status interface{ StatusCode() int }
	if errors.As(err, &status) {
		switch code := status.StatusCode(); {
		case code == http.StatusUnauthorized:
			return "unauthorized", false
		case code == http.StatusForbidden:
			return "forbidden", false
		case code == http.StatusTooManyRequests:
			return "rate_limited", true
		case code >= http.StatusInternalServerError:
			return "upstream_unavailable", true
		default:
			return "invalid_response", false
		}
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "identity") {
		return "identity_mismatch", false
	}
	if strings.Contains(lower, "decode") || strings.Contains(lower, "missing") || strings.Contains(lower, "invalid") {
		return "invalid_response", true
	}
	return "network_error", true
}

func accountInfoUnverifiedCode(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "account_unverified", "email_unverified", "email_verification_required":
		return true
	default:
		return false
	}
}

func classifyChatGPTWebAccountInfoErrors(errs ...error) (string, bool) {
	type classification struct {
		code      string
		retryable bool
	}
	classified := make([]classification, 0, len(errs))
	for _, err := range errs {
		if err == nil {
			continue
		}
		code, retryable := classifyChatGPTWebAccountInfoError(err)
		classified = append(classified, classification{code: code, retryable: retryable})
		if code == "account_unverified" || code == "interaction_required" ||
			code == "relogin_pending" || code == "reauth_required" ||
			code == "unauthorized" || code == "forbidden" || code == "identity_mismatch" {
			return code, false
		}
	}
	for _, item := range classified {
		if !item.retryable {
			return item.code, false
		}
	}
	if len(classified) > 0 {
		return classified[0].code, classified[0].retryable
	}
	return "", false
}

func chatGPTWebAccountInfoRetryAfter(errs ...error) time.Duration {
	var longest time.Duration
	for _, err := range errs {
		if err == nil {
			continue
		}
		var provider interface{ RetryAfter() *time.Duration }
		if !errors.As(err, &provider) {
			continue
		}
		retryAfter := provider.RetryAfter()
		if retryAfter != nil && *retryAfter > longest {
			longest = *retryAfter
		}
	}
	return clampChatGPTWebAccountInfoRetryAfter(longest)
}

func clampChatGPTWebAccountInfoRetryAfter(delay time.Duration) time.Duration {
	if delay <= 0 {
		return 0
	}
	if delay > chatGPTWebAccountInfoMaxRetryAfter {
		return chatGPTWebAccountInfoMaxRetryAfter
	}
	return delay
}
