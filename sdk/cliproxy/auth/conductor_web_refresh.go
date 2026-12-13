package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"
)

// chatGPTWebUnauthorizedRequestError starts credential recovery without making
// the request wait. The original error still determines whether replay is safe.
type chatGPTWebUnauthorizedRequestError struct {
	cause        error
	startRefresh func()
	skipResult   bool
	startOnce    sync.Once
}

type chatGPTWebUnauthorizedRefreshContextKey struct{}
type chatGPTWebRevokedAccessTokenContextKey struct{}

type chatGPTWebRequestRefreshFlight struct {
	done   chan struct{}
	result singleflight.Result
}

func (err *chatGPTWebUnauthorizedRequestError) Error() string {
	if err == nil || err.cause == nil {
		return "chatgpt web request unauthorized"
	}
	return err.cause.Error()
}

func (err *chatGPTWebUnauthorizedRequestError) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.cause
}

func (err *chatGPTWebUnauthorizedRequestError) StatusCode() int {
	if err == nil {
		return 0
	}
	return statusCodeFromError(err.cause)
}

func (err *chatGPTWebUnauthorizedRequestError) SkipAuthResult() bool {
	return err != nil && err.skipResult
}

func wrapChatGPTWebUnauthorizedRequestError(err error, startRefresh func()) error {
	return wrapChatGPTWebUnauthorizedRequestErrorWithResultPolicy(err, startRefresh, true)
}

func wrapChatGPTWebUnauthorizedRequestErrorWithResultPolicy(err error, startRefresh func(), skipResult bool) error {
	if err == nil {
		return nil
	}
	var wrapped *chatGPTWebUnauthorizedRequestError
	if errors.As(err, &wrapped) {
		return err
	}
	return &chatGPTWebUnauthorizedRequestError{cause: err, startRefresh: startRefresh, skipResult: skipResult}
}

func isChatGPTWebUnauthorizedRequestError(err error) bool {
	var wrapped *chatGPTWebUnauthorizedRequestError
	return errors.As(err, &wrapped)
}

func triggerChatGPTWebUnauthorizedRequestRefresh(err error) {
	var wrapped *chatGPTWebUnauthorizedRequestError
	if !errors.As(err, &wrapped) || wrapped == nil || wrapped.startRefresh == nil {
		return
	}
	wrapped.startOnce.Do(wrapped.startRefresh)
}

// RecoverChatGPTWebUnauthorizedInBackground lets per-credential maintenance
// reuse request recovery without waiting for refresh or substituting accounts.
func (m *Manager) RecoverChatGPTWebUnauthorizedInBackground(ctx context.Context, auth *Auth, err error) error {
	if cliproxyexecutor.SingleAttempt(ctx) || m == nil || auth == nil || !strings.EqualFold(auth.Provider, "chatgpt-web") || !isChatGPTWebAuthenticationRecoveryError(err) {
		return err
	}
	// Credential acquisition already owns recovery and its refresh locks. Do not
	// pass those lock-ownership markers into a second asynchronous recovery job.
	if _, held := authRequestRefreshLockFromContext(ctx, m, auth.ID); held {
		return err
	}
	wrapped := m.wrapChatGPTWebUnauthorizedRequestError(ctx, auth, err)
	triggerChatGPTWebUnauthorizedRequestRefresh(wrapped)
	return wrapped
}

func (m *Manager) wrapChatGPTWebUnauthorizedRequestError(ctx context.Context, auth *Auth, err error) error {
	if isChatGPTWebUnauthorizedRequestError(err) {
		return err
	}
	if m != nil && isUnauthorizedError(err) {
		m.chatGPTWebRequestRefreshMetrics.received.Add(1)
	}
	var lifecycleProvider interface {
		ChatGPTWebLifecycleError() *chatgptwebauth.AuthError
	}
	var revoked bool
	if errors.As(err, &lifecycleProvider) && lifecycleProvider != nil {
		lifecycle := lifecycleProvider.ChatGPTWebLifecycleError()
		revoked = lifecycle != nil && lifecycle.Code == "token_revoked"
		if lifecycle != nil && lifecycle.State == chatgptwebauth.LifecycleDead {
			reason := chatgptwebauth.SafeLifecycleReason(lifecycle.Code)
			if reason != "account_deleted" && reason != "account_deactivated" {
				if m != nil {
					m.chatGPTWebRequestRefreshMetrics.noStart.Add(1)
				}
				return wrapChatGPTWebUnauthorizedRequestErrorWithResultPolicy(err, nil, false)
			}
			if m != nil {
				m.chatGPTWebRequestRefreshMetrics.noStart.Add(1)
				m.chatGPTWebRequestRefreshMetrics.deadConfirmed.Add(1)
			}
			if m == nil || auth == nil || !isNativeChatGPTWebCredentialAuth(auth) {
				return wrapChatGPTWebUnauthorizedRequestError(err, nil)
			}
			terminalAuth := auth.Clone()
			startTerminal := func() {
				m.markChatGPTWebTerminalLifecycle(terminalAuth, lifecycle)
			}
			return wrapChatGPTWebUnauthorizedRequestError(err, startTerminal)
		}
	}
	if auth == nil {
		if m != nil {
			m.chatGPTWebRequestRefreshMetrics.noStart.Add(1)
		}
		return wrapChatGPTWebUnauthorizedRequestError(err, nil)
	}
	if !isNativeChatGPTWebCredentialAuth(auth) || !auth.LifecycleRefreshable() {
		if m != nil {
			m.chatGPTWebRequestRefreshMetrics.noStart.Add(1)
		}
		// There is no safe refresh flight for this credential. Let normal result
		// mutation persist a cooldown instead of leaving the credential ready.
		return wrapChatGPTWebUnauthorizedRequestErrorWithResultPolicy(err, nil, false)
	}
	refreshAuth := auth.Clone()
	failedAccessToken := authAccessToken(refreshAuth)
	startRefresh := func() {
		refreshCtx := context.Background()
		if ctx != nil {
			refreshCtx = context.WithoutCancel(ctx)
		}
		if revoked {
			refreshCtx = context.WithValue(refreshCtx, chatGPTWebRevokedAccessTokenContextKey{}, true)
		}
		_, errStart := m.startChatGPTWebRequestRefreshFlight(refreshCtx, refreshAuth.ID, failedAccessToken, refreshAuth, true)
		if errStart != nil {
			m.chatGPTWebRequestRefreshMetrics.noStart.Add(1)
			if !errors.Is(errStart, context.Canceled) {
				m.markChatGPTWebUnauthorizedRefreshFailure(refreshAuth, failedAccessToken)
			}
			log.Debugf("chatgpt-web credential background refresh could not start for %s: %v", refreshAuth.ID, errStart)
		}
	}
	return wrapChatGPTWebUnauthorizedRequestError(err, startRefresh)
}

func authAccessToken(auth *Auth) string {
	if token := authMetadataString(auth, "access_token"); token != "" {
		return token
	}
	if token := authMetadataString(auth, "accessToken"); token != "" {
		return token
	}
	if storage := codexStorageFallback(auth, "access_token", "accessToken"); storage != nil {
		return strings.TrimSpace(storage.AccessToken)
	}
	return ""
}

func authMetadataString(auth *Auth, key string) string {
	if auth == nil || auth.Metadata == nil {
		return ""
	}
	value, _ := auth.Metadata[key].(string)
	return strings.TrimSpace(value)
}

func authHasRefreshCredential(auth *Auth) bool {
	if auth != nil && strings.EqualFold(auth.Provider, "codex") {
		return auth.CodexRefreshGrant() != ""
	}
	if auth != nil && auth.Provider == "meta" {
		return authMetadataString(auth, "dca_token") != "" || strings.HasPrefix(authAccessToken(auth), "dca:")
	}
	return authMetadataString(auth, "refresh_token") != "" || authMetadataString(auth, "refreshToken") != ""
}

func deferUnauthorizedStreamResult(auth *Auth, err error) bool {
	if _, handled := requestScopedActionFromError(err); handled {
		return false
	}
	if auth == nil || isKnownRequestFault(err) {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(auth.Provider)) {
	case "antigravity", "copilot", "meta":
		return isUnauthorizedError(err) && authHasRefreshCredential(auth)
	case "chatgpt-web":
		return isChatGPTWebAuthenticationRecoveryError(err) && isNativeChatGPTWebCredentialAuth(auth) && auth.LifecycleRefreshable()
	default:
		return false
	}
}

func clearUnauthorizedRefreshState(auth *Auth, now time.Time, requestUnauthorized bool) []string {
	if auth == nil || auth.Disabled || auth.Status == StatusDisabled {
		return nil
	}
	unauthorized := auth.LastError != nil &&
		(auth.LastError.StatusCode() == http.StatusUnauthorized || strings.EqualFold(auth.LastError.Code, "unauthorized"))
	if !unauthorized && requestUnauthorized && auth.LastError == nil && auth.CooldownScope == cooldownScopeAuth {
		unauthorized = true
	}
	if unauthorized && !(auth.fixedCooldown && hasActiveAuthWideCooldown(auth, now)) {
		auth.LastError = nil
		auth.StatusMessage = ""
		if auth.Status == StatusError {
			auth.Status = StatusActive
		}
		if auth.CooldownScope == cooldownScopeAuth {
			auth.Unavailable = false
			auth.NextRetryAfter = time.Time{}
			auth.CooldownScope = ""
		}
	}
	resumed := make([]string, 0)
	for model, state := range auth.ModelStates {
		if state == nil || state.Status == StatusDisabled || state.LastError == nil {
			continue
		}
		if state.LastError.StatusCode() != http.StatusUnauthorized && !strings.EqualFold(state.LastError.Code, "unauthorized") {
			continue
		}
		if state.fixedCooldown && state.NextRetryAfter.After(now) {
			continue
		}
		resetModelState(state, now)
		resumed = append(resumed, model)
	}
	if len(resumed) > 0 {
		updateAggregatedAvailability(auth, now)
	}
	return resumed
}
