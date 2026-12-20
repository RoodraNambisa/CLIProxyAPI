package executor

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// Execute runs a ChatGPT Web request and translates the result to the inbound
// protocol.
func (e *ChatGPTWebExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	response, err := e.executeRuntime(ctx, auth, req, opts)
	return response, e.handleChatGPTWebRuntimeLifecycleError(ctx, auth, err)
}

// PrepareProviderRequest completes credential-independent validation before
// auth selection and returns an immutable plan shared by provider attempts.
func (e *ChatGPTWebExecutor) PrepareProviderRequest(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, operation cliproxyexecutor.RequestOperation) (any, error) {
	if operation == cliproxyexecutor.RequestOperationCount {
		return nil, cliproxyexecutor.NewProviderIncompatibleRequestPreparationError(newChatGPTWebProtocolUnavailableError())
	}
	prepared, errPrepare := e.prepareRuntimeRequestTemplate(ctx, req, opts, operation == cliproxyexecutor.RequestOperationStream)
	if errPrepare == nil {
		return prepared, nil
	}
	var retryOtherProvider interface{ RetryOtherAuth() bool }
	var formatErr *helps.ChatGPTWebImageOutputFormatError
	if errors.As(errPrepare, &formatErr) {
		return nil, cliproxyexecutor.NewProviderIncompatibleRequestPreparationError(errPrepare)
	}
	if errors.As(errPrepare, &retryOtherProvider) && retryOtherProvider.RetryOtherAuth() {
		return nil, cliproxyexecutor.NewProviderIncompatibleRequestPreparationError(errPrepare)
	}
	return nil, cliproxyexecutor.NewGlobalProviderRequestPreparationError(errPrepare)
}

// DeferAuthRequestCommitUntilUpstream reports that the executor commits the
// auth request slot immediately before its first model upstream request.
func (*ChatGPTWebExecutor) DeferAuthRequestCommitUntilUpstream() bool {
	return true
}

// ExecuteStream runs a streaming ChatGPT Web request.
func (e *ChatGPTWebExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	result, err := e.executeRuntimeStream(ctx, auth, req, opts)
	return result, e.handleChatGPTWebRuntimeLifecycleError(ctx, auth, err)
}

func (e *ChatGPTWebExecutor) handleChatGPTWebRuntimeLifecycleError(ctx context.Context, auth *cliproxyauth.Auth, err error) error {
	if err == nil || e == nil || e.manager == nil || auth == nil {
		return err
	}
	var classified interface {
		ChatGPTWebLifecycleError() *chatgptwebauth.AuthError
	}
	if !errors.As(err, &classified) {
		return err
	}
	authError := classified.ChatGPTWebLifecycleError()
	if authError == nil || authError.State != chatgptwebauth.LifecycleDead {
		return err
	}
	updated := auth.Clone()
	setChatGPTWebLifecycle(updated, cliproxyauth.LifecycleStateDead, authError.Code, e.currentTime())
	chatgptwebauth.RecordLifecycleFailure(updated.Metadata, authError)
	persistCtx := context.Background()
	if ctx != nil {
		persistCtx = context.WithoutCancel(ctx)
	}
	_, current, errUpdate := e.manager.UpdateIfCurrent(persistCtx, auth, updated)
	if errUpdate != nil {
		log.WithFields(log.Fields{
			"auth_id":    auth.ID,
			"error_code": chatgptwebauth.SafeLifecycleReason(authError.Code),
		}).WithError(errUpdate).Warn("chatgpt web runtime account termination could not be persisted")
	} else if current {
		log.WithFields(log.Fields{
			"auth_id":    auth.ID,
			"error_code": chatgptwebauth.SafeLifecycleReason(authError.Code),
		}).Warn("chatgpt web runtime account is permanently unavailable")
	}
	return err
}

// CountTokens is not exposed by the ChatGPT Web upstream.
func (e *ChatGPTWebExecutor) CountTokens(context.Context, *cliproxyauth.Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, newChatGPTWebProtocolUnavailableError()
}

// HttpRequest is completed with the ChatGPT Web protocol integration.
func (e *ChatGPTWebExecutor) HttpRequest(context.Context, *cliproxyauth.Auth, *http.Request) (*http.Response, error) {
	return nil, newChatGPTWebProtocolUnavailableError()
}

// ShouldPrepareRequestAuth reports whether the access token is missing or near expiry.
func (e *ChatGPTWebExecutor) ShouldPrepareRequestAuth(auth *cliproxyauth.Auth) bool {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) || !auth.LifecycleRefreshable() {
		return false
	}
	credential, err := chatgptwebauth.ParseCredential(auth.Metadata)
	if err != nil || strings.TrimSpace(credential.AccessToken) == "" {
		return true
	}
	expiresAt, ok := chatGPTWebCredentialExpiry(credential)
	if credential.RefreshStrategy == chatgptwebauth.RefreshStrategyTokenOnly {
		return ok && !expiresAt.After(e.currentTime())
	}
	return ok && !expiresAt.After(e.currentTime().Add(chatgptwebauth.DefaultRefreshLead))
}

// ShouldRefresh applies refresh-strategy-aware background scheduling.
func (e *ChatGPTWebExecutor) ShouldRefresh(now time.Time, auth *cliproxyauth.Auth) bool {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) || !auth.LifecycleRefreshable() {
		return false
	}
	credential, err := chatgptwebauth.ParseCredential(auth.Metadata)
	if err != nil || strings.TrimSpace(credential.AccessToken) == "" {
		return true
	}
	if credential.ImportSessionPending {
		return true
	}
	expiresAt, ok := chatGPTWebCredentialExpiry(credential)
	if credential.RefreshStrategy == chatgptwebauth.RefreshStrategyTokenOnly {
		return ok && !expiresAt.After(now)
	}
	return ok && !expiresAt.After(now.Add(chatgptwebauth.DefaultRefreshLead))
}

// PrepareRequestAuth refreshes an expiring token before execution. Terminal
// failures persist their lifecycle state while the returned error moves the
// current request to another credential without recording an auth failure.
func (e *ChatGPTWebExecutor) PrepareRequestAuth(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	updated, refreshErr, terminal := e.refreshCredential(ctx, auth, false)
	if refreshErr == nil {
		return updated, nil
	}
	if terminal {
		return updated, newChatGPTWebCredentialUnavailableError(refreshErr, true)
	}
	return nil, newChatGPTWebCredentialUnavailableError(refreshErr, false)
}

// Refresh implements the background refresh contract. Terminal failures are
// installed as lifecycle transitions and therefore return no manager-level
// refresh error; transient infrastructure errors remain retryable.
func (e *ChatGPTWebExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	updated, refreshErr, terminal := e.refreshCredential(ctx, auth, false)
	if refreshErr == nil {
		return updated, nil
	}
	if terminal {
		return updated, newChatGPTWebCredentialUnavailableError(refreshErr, true)
	}
	return nil, newChatGPTWebCredentialUnavailableError(refreshErr, false)
}

// RefreshToCompletion keeps waiting for a provider-owned token exchange after
// it starts so rotating refresh tokens cannot be discarded by caller timeout.
func (e *ChatGPTWebExecutor) RefreshToCompletion(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	updated, refreshErr, terminal := e.refreshCredential(ctx, auth, true)
	if refreshErr == nil {
		return updated, nil
	}
	if terminal {
		return updated, newChatGPTWebCredentialUnavailableError(refreshErr, true)
	}
	return nil, newChatGPTWebCredentialUnavailableError(refreshErr, false)
}

// RejectRevokedAccessToken keeps explicitly revoked credentials out of routing
// and delegates recovery to the existing bounded re-login queue.
func (e *ChatGPTWebExecutor) RejectRevokedAccessToken(auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	return e.chatGPTWebUnauthorizedRefreshLifecycleResult(auth, "token_revoked",
		cliproxyauth.ChatGPTWebRequestRefreshOutcomeTokenRevoked, http.StatusUnauthorized)
}

// Login exposes the provider-local login implementation to management tasks.
func (e *ChatGPTWebExecutor) Login(ctx context.Context, input chatgptwebauth.LoginInput) (*chatgptwebauth.Credential, error) {
	if e == nil || e.authService == nil {
		return nil, errors.New("chatgpt web authentication service is unavailable")
	}
	return e.loginWithRuntimeSnapshot(ctx, input, e.configSnapshot())
}

func (e *ChatGPTWebExecutor) loginWithRuntimeSnapshot(ctx context.Context, input chatgptwebauth.LoginInput, cfg *config.Config) (*chatgptwebauth.Credential, error) {
	enabled := true
	if cfg != nil {
		enabled = cfg.ChatGPTWeb.TrustAnchorsEnabled()
	}
	ctx = chatgptwebauth.WithTLSOptions(ctx, chatgptwebauth.TLSOptions{TrustAnchorsEnabled: enabled})
	if cfg != nil {
		ctx = chatgptwebauth.WithBrowserRegionPolicy(ctx, cfg.ChatGPTWeb, proxyregion.Route{ProxyURL: input.ProxyURL})
	}
	if e.sentinelCompute != nil {
		ctx = chatgptwebauth.WithSentinelComputePool(ctx, e.sentinelCompute)
	}
	if cfg != nil {
		input.AllowAutoAPI798 = cfg.ChatGPTWeb.API798AutoLoginEnabled
	}
	if input.BeginSentinelObserver == nil && e.sentinelRuntime != nil {
		input.BeginSentinelObserver = func(ctx context.Context, request chatgptwebauth.SentinelSDKRequest) (chatgptwebauth.SentinelObserverHandle, error) {
			observer, errBegin := e.sentinelRuntime.BeginObserver(ctx, request)
			if observer == nil {
				return nil, errBegin
			}
			return observer, errBegin
		}
	}
	if !input.LoginProxyResolved {
		input.LoginProxy = chatGPTWebLoginProxySnapshot(cfg)
		input.LoginProxyResolved = true
	}
	if input.LoginProxy.Enabled {
		input.ProxyURL = ""
	}
	return e.authService.Login(ctx, input)
}

// LoginProxySnapshot returns one immutable login-only proxy configuration copy.
func (e *ChatGPTWebExecutor) LoginProxySnapshot() chatgptwebauth.LoginProxyConfig {
	return chatGPTWebLoginProxySnapshot(e.configSnapshot())
}

func chatGPTWebLoginProxySnapshot(cfg *config.Config) chatgptwebauth.LoginProxyConfig {
	if cfg == nil {
		return chatgptwebauth.LoginProxyConfig{}
	}
	resolved := cfg.ChatGPTWeb.LoginProxy.Resolved()
	return chatgptwebauth.LoginProxyConfig{
		Enabled:            resolved.Enabled,
		URLTemplate:        resolved.URLTemplate,
		PlaceholderCharset: resolved.PlaceholderCharset,
		RotateOnRetry:      resolved.RotateOnRetry,
		RequestAttempts:    resolved.RequestAttempts,
		FlowAttempts:       resolved.FlowAttempts,
		RetryDelay:         time.Duration(resolved.RetryDelayMilliseconds) * time.Millisecond,
		AcquisitionTimeout: time.Duration(resolved.AcquisitionTimeoutSeconds) * time.Second,
	}
}

// NormalizeImportedCredential validates and refreshes one imported credential
// before management persists it.
func (e *ChatGPTWebExecutor) NormalizeImportedCredential(ctx context.Context, credential *chatgptwebauth.Credential, proxyURL string) (*chatgptwebauth.Credential, error) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	if e == nil || e.authService == nil || credential == nil {
		return nil, errors.New("chatgpt web imported credential is unavailable")
	}
	result := cloneChatGPTWebCredential(credential)
	var err error
	switch result.RefreshStrategy {
	case chatgptwebauth.RefreshStrategyWebOAuthRT:
		result, err = e.authService.Refresh(ctx, *result, proxyURL)
	case chatgptwebauth.RefreshStrategyChatGPTSession:
		if e.shouldRefreshImportedSessionCredential(result) {
			result, err = e.authService.RefreshSession(ctx, *result, proxyURL)
		}
	case chatgptwebauth.RefreshStrategyCodexSource:
		result, err, _ = e.refreshFromCodexSource(ctx, result)
	case chatgptwebauth.RefreshStrategyTokenOnly:
		if expiresAt, ok := chatGPTWebCredentialExpiry(result); strings.TrimSpace(result.AccessToken) == "" || ok && !expiresAt.After(e.currentTime()) {
			err = newChatGPTWebRefreshModeError("token_only_expired", "token-only credential requires a new access token")
		}
	default:
		err = newChatGPTWebRefreshModeError("refresh_strategy_invalid", "chatgpt web refresh strategy is invalid")
	}
	if err != nil {
		return result, err
	}
	if result == nil || strings.TrimSpace(result.AccessToken) == "" {
		return result, newChatGPTWebRefreshModeError("access_token_missing", "chatgpt web access token is empty")
	}
	now := e.currentTime().UTC().Format(time.RFC3339)
	result.LifecycleState = chatgptwebauth.LifecycleActive
	result.LifecycleReason = ""
	result.LifecycleUpdatedAt = now
	return result, nil
}

func (e *ChatGPTWebExecutor) shouldRefreshImportedSessionCredential(credential *chatgptwebauth.Credential) bool {
	if credential == nil || strings.TrimSpace(credential.AccessToken) == "" {
		return true
	}
	cfg := e.configSnapshot()
	if cfg == nil || cfg.ChatGPTWeb.ForceSessionRefreshOnImportEnabled() {
		return true
	}
	expiresAt, known := chatGPTWebCredentialExpiry(credential)
	return known && !expiresAt.After(e.currentTime())
}

// BeginLoginOperation serializes an account login through persistence with
// background and manual re-login operations for the same email address.
func (e *ChatGPTWebExecutor) BeginLoginOperation(ctx context.Context, email string) (context.Context, func(), error) {
	if e == nil {
		return nil, nil, errors.New("chatgpt web executor is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := strings.ToLower(strings.TrimSpace(email))
	if key == "" {
		return nil, nil, errors.New("chatgpt web login email is empty")
	}

	e.backgroundMu.Lock()
	if e.closed {
		e.backgroundMu.Unlock()
		return nil, nil, context.Canceled
	}
	if e.lifecycleCtx == nil {
		e.lifecycleCtx, e.lifecycleCancel = context.WithCancel(context.Background())
	}
	lifecycleCtx := e.lifecycleCtx
	if e.loginCoordinator == nil {
		e.loginCoordinator = NewChatGPTWebLoginCoordinator()
	}
	coordinator := e.loginCoordinator
	e.loginWG.Add(1)
	e.backgroundMu.Unlock()

	gate := coordinator.retain(key)

	operationCtx, cancelOperation := context.WithCancel(ctx)
	stopLifecycleCancel := context.AfterFunc(lifecycleCtx, cancelOperation)
	select {
	case gate.signal <- struct{}{}:
	case <-operationCtx.Done():
		stopLifecycleCancel()
		cancelOperation()
		coordinator.release(key, gate, false)
		e.loginWG.Done()
		return nil, nil, operationCtx.Err()
	}

	var once sync.Once
	release := func() {
		once.Do(func() {
			stopLifecycleCancel()
			cancelOperation()
			coordinator.release(key, gate, true)
			e.loginWG.Done()
		})
	}
	return operationCtx, release, nil
}

func (coordinator *ChatGPTWebLoginCoordinator) retain(key string) *chatGPTWebLoginGate {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	if coordinator.gates == nil {
		coordinator.gates = make(map[string]*chatGPTWebLoginGate)
	}
	gate := coordinator.gates[key]
	if gate == nil {
		gate = &chatGPTWebLoginGate{signal: make(chan struct{}, 1)}
		coordinator.gates[key] = gate
	}
	gate.refs++
	return gate
}

func (coordinator *ChatGPTWebLoginCoordinator) release(key string, gate *chatGPTWebLoginGate, acquired bool) {
	if acquired {
		<-gate.signal
	}
	coordinator.mu.Lock()
	gate.refs--
	if gate.refs == 0 && coordinator.gates[key] == gate {
		delete(coordinator.gates, key)
	}
	coordinator.mu.Unlock()
}

// AutoReloginEnabled reports the provider-wide re-login setting.
func (e *ChatGPTWebExecutor) AutoReloginEnabled() bool {
	cfg := e.configSnapshot()
	return cfg != nil && cfg.ChatGPTWeb.AutoRelogin
}

func (e *ChatGPTWebExecutor) sessionCookieRefreshOnTokenFailureEnabled() bool {
	cfg := e.configSnapshot()
	return cfg != nil && cfg.ChatGPTWeb.SessionCookieRefreshOnTokenFailure
}

func (e *ChatGPTWebExecutor) invalidPasskeyResponseAsDeadEnabled() bool {
	return chatGPTWebInvalidPasskeyResponseAsDeadEnabled(e.configSnapshot())
}

func chatGPTWebInvalidPasskeyResponseAsDeadEnabled(cfg *config.Config) bool {
	return cfg != nil && cfg.ChatGPTWeb.InvalidPasskeyResponseAsDead
}

func (e *ChatGPTWebExecutor) api798AutoLoginEnabled() bool {
	cfg := e.configSnapshot()
	return cfg != nil && cfg.ChatGPTWeb.API798AutoLoginEnabled
}

func (e *ChatGPTWebExecutor) credentialCanRelogin(credential *chatgptwebauth.Credential) bool {
	return chatGPTWebCredentialCanRelogin(credential, e.api798AutoLoginEnabled())
}

// TriggerBackgroundRelogin enqueues a bounded re-login task for the current
// auth generation. Duplicate triggers share one lightweight queue entry.
func (e *ChatGPTWebExecutor) TriggerBackgroundRelogin(expected *cliproxyauth.Auth) bool {
	result := e.triggerBackgroundRelogin(expected)
	return result == chatGPTWebReloginEnqueueAccepted || result == chatGPTWebReloginEnqueueDeduplicated
}

func (e *ChatGPTWebExecutor) triggerBackgroundRelogin(expected *cliproxyauth.Auth) chatGPTWebReloginEnqueueResult {
	if e == nil || e.manager == nil || !e.AutoReloginEnabled() || expected == nil {
		return chatGPTWebReloginEnqueueRejected
	}
	current, ok := e.manager.GetByID(expected.ID)
	if !ok || current == nil || current.LifecycleState() != cliproxyauth.LifecycleStateReloginPending ||
		(expected.RuntimeInstanceID() != "" && current.RuntimeInstanceID() != expected.RuntimeInstanceID()) {
		return chatGPTWebReloginEnqueueRejected
	}
	expected = current
	credential, errCredential := chatgptwebauth.ParseCredential(expected.Metadata)
	if errCredential != nil || !e.credentialCanRelogin(credential) {
		return chatGPTWebReloginEnqueueRejected
	}
	if e.backgroundQueue != nil {
		result := e.backgroundQueue.enqueueAuth(expected)
		switch result {
		case chatGPTWebReloginEnqueueBackpressured:
			e.markBackgroundReloginBackpressure(expected)
		}
		return result
	}
	return chatGPTWebReloginEnqueueRejected
}

// BackgroundReloginSnapshot returns bounded queue activity without exposing
// credential material.
func (e *ChatGPTWebExecutor) BackgroundReloginSnapshot() chatgptwebauth.BackgroundReloginRuntimeSnapshot {
	if e == nil || e.backgroundQueue == nil {
		return chatgptwebauth.BackgroundReloginRuntimeSnapshot{}
	}
	return e.backgroundQueue.snapshot()
}

func (e *ChatGPTWebExecutor) markBackgroundReloginBackpressure(expected *cliproxyauth.Auth) {
	if e == nil || e.manager == nil || expected == nil {
		return
	}
	current, ok := e.manager.GetByID(expected.ID)
	if !ok || current == nil || chatGPTWebReloginGenerationKey(current) != chatGPTWebReloginGenerationKey(expected) {
		return
	}
	if chatGPTWebLifecycleReason(current) == "auto_relogin_backpressure" {
		return
	}
	updatedAt := e.currentTime().UTC().Format(time.RFC3339)
	if _, _, errUpdate := e.manager.MutateRuntimeMetadataIfCurrent(context.Background(), current, func(auth *cliproxyauth.Auth) {
		if auth.Metadata == nil {
			auth.Metadata = make(map[string]any)
		}
		auth.Metadata["lifecycle_state"] = cliproxyauth.LifecycleStateReloginPending
		auth.Metadata["lifecycle_reason"] = "auto_relogin_backpressure"
		auth.Metadata["lifecycle_updated_at"] = updatedAt
	}); errUpdate != nil {
		log.WithError(errUpdate).Warn("chatgpt web auto re-login backpressure could not be persisted")
	}
}

// SyncUnauthorizedRecovery moves only a safely resolvable historical
// session-expired credential into the existing bounded re-login queue.
func (e *ChatGPTWebExecutor) SyncUnauthorizedRecovery(expected *cliproxyauth.Auth) bool {
	result := e.syncUnauthorizedRecovery(e.lifecycleContext(), expected)
	return result == chatGPTWebReloginEnqueueAccepted || result == chatGPTWebReloginEnqueueDeduplicated
}

func (e *ChatGPTWebExecutor) syncUnauthorizedRecovery(ctx context.Context, expected *cliproxyauth.Auth) chatGPTWebReloginEnqueueResult {
	if e == nil || e.manager == nil || !e.AutoReloginEnabled() || expected == nil ||
		expected.LifecycleState() != cliproxyauth.LifecycleStateReauthRequired ||
		chatGPTWebLifecycleReason(expected) != "session_expired" {
		return chatGPTWebReloginEnqueueRejected
	}
	if expected.NextRetryAfter.After(e.currentTime()) {
		return chatGPTWebReloginEnqueueRejected
	}
	credential, errCredential := chatgptwebauth.ParseCredential(expected.Metadata)
	if errCredential != nil || !e.credentialCanRelogin(credential) {
		return chatGPTWebReloginEnqueueRejected
	}
	updated := expected.Clone()
	setChatGPTWebLifecycle(updated, cliproxyauth.LifecycleStateReloginPending, "session_expired", e.currentTime())
	installed, current, errUpdate := e.manager.UpdateIfCurrent(ctx, expected, updated)
	if errUpdate != nil {
		log.WithError(errUpdate).Warn("chatgpt web historical session recovery could not be persisted")
		return chatGPTWebReloginEnqueueRejected
	}
	if !current || installed == nil {
		return chatGPTWebReloginEnqueueRejected
	}
	return e.triggerBackgroundRelogin(installed)
}
