package executor

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"golang.org/x/net/http/httpproxy"
	"golang.org/x/sync/singleflight"
)

func (e *ChatGPTWebExecutor) refreshCredential(ctx context.Context, auth *cliproxyauth.Auth, waitForCompletion bool) (*cliproxyauth.Auth, error, bool) {
	if e == nil || e.authService == nil || auth == nil {
		return nil, errors.New("chatgpt web refresh is unavailable"), false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	if errContext := ctx.Err(); errContext != nil {
		return nil, errContext, false
	}
	credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential != nil {
		updated := auth.Clone()
		setChatGPTWebLifecycle(updated, cliproxyauth.LifecycleStateReauthRequired, "credential_invalid", e.currentTime())
		return updated, fmt.Errorf("parse chatgpt web credential: %w", errCredential), true
	}
	chatgptwebauth.ResolveCredentialPersona(credential, auth.ID)
	if errIdentity := chatgptwebauth.EnsureCredentialRuntimeIDsForURL(credential, chatgptwebauth.CredentialRuntimeIdentityReader(auth.ID, credential), e.chatGPTWebBaseURL()); errIdentity != nil {
		return nil, fmt.Errorf("initialize chatgpt web browser identity: %w", errIdentity), false
	}
	key := chatGPTWebRefreshKey(auth)
	if !e.beginRefreshWait() {
		return nil, context.Canceled, false
	}
	resultChannel := e.refreshGroup.DoChan(key, func() (any, error) {
		var acquisitionCtx context.Context
		var cancel context.CancelFunc
		if credential.RefreshStrategy == chatgptwebauth.RefreshStrategyCodexSource {
			acquisitionCtx, cancel = e.acquisitionContextWithValues(ctx)
		} else {
			acquisitionCtx, cancel = e.acquisitionContext()
		}
		defer cancel()
		acquisitionCtx = chatgptwebauth.WithTLSOptions(acquisitionCtx, e.chatGPTWebTLSOptions(ctx))
		acquisitionCtx, release, active := auth.BeginRuntimeExecution(acquisitionCtx)
		if !active {
			return chatGPTWebRefreshResult{err: context.Canceled}, nil
		}
		defer release()
		result, errRefresh, terminal := e.refreshByStrategy(acquisitionCtx, auth, credential)
		return chatGPTWebRefreshResult{credential: result, err: errRefresh, terminal: terminal}, nil
	})
	trackedResult := make(chan singleflight.Result, 1)
	go func() {
		defer e.refreshWG.Done()
		if result, ok := <-resultChannel; ok {
			trackedResult <- result
		}
		close(trackedResult)
	}()
	var flightResult singleflight.Result
	if waitForCompletion || credential.RefreshStrategy == chatgptwebauth.RefreshStrategyCodexSource {
		result, ok := <-trackedResult
		if !ok {
			return nil, errors.New("chatgpt web refresh ended without a result"), false
		}
		flightResult = result
	} else {
		select {
		case <-ctx.Done():
			return nil, ctx.Err(), false
		case result, ok := <-trackedResult:
			if !ok {
				return nil, errors.New("chatgpt web refresh ended without a result"), false
			}
			flightResult = result
		}
	}
	if errLifecycle := e.lifecycleContext().Err(); errLifecycle != nil {
		return nil, errLifecycle, false
	}
	if flightResult.Err != nil {
		return nil, flightResult.Err, false
	}
	result, ok := flightResult.Val.(chatGPTWebRefreshResult)
	if !ok {
		return nil, errors.New("chatgpt web refresh returned an invalid result"), false
	}
	result.credential = cloneChatGPTWebCredential(result.credential)
	if result.err == nil && result.credential != nil {
		if expiresAt, known := chatGPTWebCredentialExpiry(result.credential); known && !expiresAt.After(e.currentTime()) {
			// Retain rotated recovery material, but never publish expired output as
			// a successful refresh or advance its last-success timestamp.
			result.credential.LastRefreshAt = credential.LastRefreshAt
			result.err = newChatGPTWebRefreshModeError("access_token_expired", "chatgpt web refresh returned an expired access token")
			result.terminal = true
		}
	}
	if result.err == nil {
		if result.credential == nil {
			return nil, errors.New("chatgpt web refresh returned no credential"), false
		}
		// The Manager persists the returned credential as the refresh result.
		// Clearing the import intent here prevents a successful background refresh
		// from being scheduled repeatedly after the returned auth is installed.
		result.credential.ImportSessionPending = false
		return applyChatGPTWebCredential(auth, result.credential), nil, false
	}
	if !result.terminal && !chatgptwebauth.IsTerminal(result.err) {
		return nil, result.err, false
	}
	if result.credential == nil {
		result.credential = credential
	}
	state := string(result.credential.LifecycleState)
	if authError, okAuthError := chatgptwebauth.AsAuthError(result.err); okAuthError {
		state = string(authError.State)
	}
	strategy := result.credential.RefreshStrategy
	if strategy == chatgptwebauth.RefreshStrategyCodexSource ||
		strategy == chatgptwebauth.RefreshStrategyTokenOnly && !e.credentialCanRelogin(result.credential) {
		state = cliproxyauth.LifecycleStateReauthRequired
	} else if state != cliproxyauth.LifecycleStateDead && state != cliproxyauth.LifecycleStateInteractionRequired {
		if e.AutoReloginEnabled() && e.credentialCanRelogin(result.credential) {
			state = cliproxyauth.LifecycleStateReloginPending
		} else {
			state = cliproxyauth.LifecycleStateReauthRequired
		}
	}
	reason := chatGPTWebErrorCode(result.err)
	result.credential.LifecycleState = chatgptwebauth.LifecycleState(state)
	result.credential.LifecycleReason = reason
	result.credential.LifecycleUpdatedAt = e.currentTime().UTC().Format(time.RFC3339)
	result.credential.RecordLifecycleFailure(result.err)
	return applyChatGPTWebCredential(auth, result.credential), result.err, true
}

func (e *ChatGPTWebExecutor) beginRefreshWait() bool {
	e.backgroundMu.Lock()
	defer e.backgroundMu.Unlock()
	if e.closed {
		return false
	}
	e.refreshWG.Add(1)
	return true
}

type chatGPTWebRefreshResult struct {
	credential *chatgptwebauth.Credential
	err        error
	terminal   bool
}

func (e *ChatGPTWebExecutor) refreshByStrategy(ctx context.Context, auth *cliproxyauth.Auth, credential *chatgptwebauth.Credential) (*chatgptwebauth.Credential, error, bool) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	policy, errPolicy := e.browserRegionPolicy(auth)
	if errPolicy != nil {
		return nil, errPolicy, true
	}
	ctx = chatgptwebauth.WithBrowserRegionPolicy(ctx, policy, proxyregion.Route{ProxyURL: e.proxyURLForTarget(auth, e.chatGPTWebBaseURL()), BindingID: auth.EffectiveProxyBindingID(), OwnerID: auth.ID})
	if credential == nil {
		return nil, newChatGPTWebRefreshModeError("credential_invalid", "chatgpt web credential is invalid"), true
	}
	if e.sessionCookieRefreshEligible(credential) {
		result, errRefresh := e.authService.RefreshSession(
			ctx,
			*credential,
			e.proxyURLForTarget(auth, chatgptwebauth.SessionBaseURL),
		)
		return classifyChatGPTWebSessionCookieRefresh(result, errRefresh, e.api798AutoLoginEnabled())
	}
	switch credential.RefreshStrategy {
	case chatgptwebauth.RefreshStrategyWebOAuthRT:
		result, err := e.authService.Refresh(ctx, *credential, e.proxyURLForTarget(auth, chatgptwebauth.AuthBaseURL))
		return result, err, false
	case chatgptwebauth.RefreshStrategyChatGPTSession:
		result, err := e.authService.RefreshSession(ctx, *credential, e.proxyURLForTarget(auth, chatgptwebauth.SessionBaseURL))
		if e.sessionCookieRefreshOnTokenFailureEnabled() && !chatGPTWebCredentialHasCompletePasswordLogin(credential) {
			return classifyChatGPTWebSessionCookieRefresh(result, err, e.api798AutoLoginEnabled())
		}
		return result, err, false
	case chatgptwebauth.RefreshStrategyCodexSource:
		return e.refreshFromCodexSource(ctx, credential)
	case chatgptwebauth.RefreshStrategyTokenOnly:
		return cloneChatGPTWebCredential(credential), newChatGPTWebRefreshModeError("token_only_expired", "token-only credential requires a new access token"), true
	default:
		return cloneChatGPTWebCredential(credential), newChatGPTWebRefreshModeError("refresh_strategy_invalid", "chatgpt web refresh strategy is invalid"), true
	}
}

func (e *ChatGPTWebExecutor) sessionCookieRefreshEligible(credential *chatgptwebauth.Credential) bool {
	return e.sessionCookieRefreshOnTokenFailureEnabled() &&
		credential != nil &&
		credential.RefreshStrategy != chatgptwebauth.RefreshStrategyChatGPTSession &&
		credential.RefreshStrategy != chatgptwebauth.RefreshStrategyCodexSource &&
		!chatGPTWebCredentialHasCompletePasswordLogin(credential) &&
		chatgptwebauth.HasSessionCookie(credential.Cookies)
}

func chatGPTWebCredentialHasCompletePasswordLogin(credential *chatgptwebauth.Credential) bool {
	return credential != nil &&
		strings.TrimSpace(credential.Email) != "" &&
		strings.TrimSpace(credential.Password) != "" &&
		strings.TrimSpace(credential.TOTPSecret) != ""
}

func classifyChatGPTWebSessionCookieRefresh(
	credential *chatgptwebauth.Credential,
	err error,
	allowAutoAPI798 bool,
) (*chatgptwebauth.Credential, error, bool) {
	if err == nil {
		return credential, nil, false
	}
	authError, ok := chatgptwebauth.AsAuthError(err)
	if !ok || (authError.Code != "session_expired" && authError.Code != "access_token_missing") {
		return credential, err, false
	}
	if authError.Retryable || !authError.Terminal || authError.Cloudflare ||
		(authError.DiagnosticCode != "" && authError.DiagnosticCode != authError.Code) {
		return credential, err, false
	}
	promoted := *authError
	targetState := chatgptwebauth.LifecycleDead
	if chatGPTWebCredentialCanRelogin(credential, allowAutoAPI798) {
		targetState = chatgptwebauth.LifecycleReauthRequired
	}
	promoted.State = targetState
	promoted.LifecycleState = targetState
	promoted.Retryable = false
	promoted.Terminal = true
	if credential != nil {
		credential = cloneChatGPTWebCredential(credential)
		credential.LifecycleState = targetState
		credential.LifecycleReason = chatgptwebauth.SafeLifecycleReason(promoted.Code)
	}
	return credential, &promoted, true
}

func (e *ChatGPTWebExecutor) refreshFromCodexSource(ctx context.Context, credential *chatgptwebauth.Credential) (*chatgptwebauth.Credential, error, bool) {
	result := cloneChatGPTWebCredential(credential)
	if e == nil || e.manager == nil {
		return result, newChatGPTWebRefreshModeError("source_auth_missing", "linked codex credential is unavailable"), true
	}
	sourceToken, errRefresh := e.manager.RefreshLinkedCodexSource(
		ctx,
		credential.SourceAuthID,
		credential.SourceCredentialUID,
		credential.AccessToken,
		credential.SourceIdentity,
	)
	if errRefresh != nil {
		var coded interface{ ChatGPTWebErrorCode() string }
		if errors.As(errRefresh, &coded) {
			return result, errRefresh, true
		}
		return result, errRefresh, false
	}
	result.AccessToken = sourceToken.AccessToken
	result.IDToken = ""
	result.Expired = sourceToken.Expired
	if email := strings.TrimSpace(sourceToken.Email); email != "" {
		result.Email = email
	}
	result.AccountID = strings.TrimSpace(sourceToken.AccountID)
	result.SourceIdentity = cliproxyauth.MergeChatGPTWebCredentialReferenceValues(result.SourceIdentity, sourceToken.Identity)
	result.LastRefreshAt = e.currentTime().UTC().Format(time.RFC3339)
	result.LifecycleState = chatgptwebauth.LifecycleActive
	result.LifecycleReason = ""
	result.LifecycleUpdatedAt = result.LastRefreshAt
	return result, nil, false
}

func chatGPTWebCredentialCanRelogin(credential *chatgptwebauth.Credential, allowAutoAPI798 bool) bool {
	_, errResolve := chatgptwebauth.ResolveLoginMethod(credential, allowAutoAPI798)
	return errResolve == nil
}

type chatGPTWebRefreshModeError struct {
	code    string
	message string
}

func newChatGPTWebRefreshModeError(code, message string) *chatGPTWebRefreshModeError {
	return &chatGPTWebRefreshModeError{code: strings.TrimSpace(code), message: strings.TrimSpace(message)}
}

func (e *chatGPTWebRefreshModeError) Error() string {
	if e == nil || e.message == "" {
		return "chatgpt web credential refresh failed"
	}
	return e.message
}

func (e *chatGPTWebRefreshModeError) ChatGPTWebErrorCode() string {
	if e == nil {
		return ""
	}
	return e.code
}

type chatGPTWebReloginResult struct {
	auth    *cliproxyauth.Auth
	current bool
	err     error
}

type chatGPTWebReloginFlight struct {
	key               string
	done              chan struct{}
	cancel            context.CancelFunc
	modeChanged       chan struct{}
	waiters           int
	manualWaiters     int
	mode              chatGPTWebReloginMode
	restartBackground bool
	completed         bool
	canceling         bool
	result            chatGPTWebReloginResult
}

type chatGPTWebReloginMode uint8

const (
	chatGPTWebReloginModePending chatGPTWebReloginMode = iota
	chatGPTWebReloginModeManual
	chatGPTWebReloginModeBackground
)

func cloneChatGPTWebCredential(credential *chatgptwebauth.Credential) *chatgptwebauth.Credential {
	if credential == nil {
		return nil
	}
	clone := *credential
	if credential.Cookies != nil {
		clone.Cookies = append(make([]chatgptwebauth.Cookie, 0, len(credential.Cookies)), credential.Cookies...)
	}
	if credential.WebAuthn != nil {
		webAuthn := *credential.WebAuthn
		webAuthn.Transports = append([]string(nil), credential.WebAuthn.Transports...)
		clone.WebAuthn = &webAuthn
	}
	clone.AdvancedAccountSecurity = chatgptwebauth.CloneAdvancedAccountSecurityCredential(credential.AdvancedAccountSecurity)
	return &clone
}

func cloneChatGPTWebAuth(auth *cliproxyauth.Auth) *cliproxyauth.Auth {
	clone := auth.Clone()
	if clone == nil || auth.Metadata == nil {
		return clone
	}
	credential, err := chatgptwebauth.ParseCredential(auth.Metadata)
	if err != nil {
		return clone
	}
	clone.Metadata = make(map[string]any, len(auth.Metadata))
	for key, value := range auth.Metadata {
		clone.Metadata[key] = value
	}
	cloneChatGPTWebCredential(credential).ApplyToMetadata(clone.Metadata)
	return clone
}

func applyChatGPTWebCredential(auth *cliproxyauth.Auth, credential *chatgptwebauth.Credential) *cliproxyauth.Auth {
	updated := auth.Clone()
	if updated == nil {
		return nil
	}
	if updated.Metadata == nil {
		updated.Metadata = make(map[string]any)
	}
	cloneChatGPTWebCredential(credential).ApplyToMetadata(updated.Metadata)
	return updated
}

func setChatGPTWebLifecycle(auth *cliproxyauth.Auth, state, reason string, now time.Time) {
	if auth == nil {
		return
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata["lifecycle_state"] = state
	auth.Metadata["lifecycle_reason"] = chatgptwebauth.SafeLifecycleReason(reason)
	auth.Metadata["lifecycle_updated_at"] = now.UTC().Format(time.RFC3339)
	chatgptwebauth.RecordLifecycleFailure(auth.Metadata, nil)
}

func chatGPTWebCredentialExpiry(credential *chatgptwebauth.Credential) (time.Time, bool) {
	if credential == nil {
		return time.Time{}, false
	}
	return (&cliproxyauth.Auth{Provider: chatgptwebauth.Provider, Metadata: map[string]any{
		"access_token": credential.AccessToken,
		"expired":      credential.Expired,
	}}).AccessTokenExpirationTime()
}

func chatGPTWebRefreshKey(auth *cliproxyauth.Auth) string {
	if auth == nil {
		return ""
	}
	material := ""
	if credential, err := chatgptwebauth.ParseCredential(auth.Metadata); err == nil {
		material = string(credential.RefreshStrategy) + "\x00"
		switch credential.RefreshStrategy {
		case chatgptwebauth.RefreshStrategyWebOAuthRT:
			material += credential.RefreshToken
		case chatgptwebauth.RefreshStrategyChatGPTSession:
			cookies, _ := json.Marshal(credential.Cookies)
			material += string(cookies)
		case chatgptwebauth.RefreshStrategyCodexSource:
			material += credential.SourceAuthID + "\x00" + credential.SourceCredentialUID
		default:
			material += credential.AccessToken
		}
	}
	digest := sha256.Sum256([]byte(material))
	return auth.ID + ":" + auth.RuntimeInstanceID() + ":" + fmt.Sprintf("%x", digest[:8])
}

func chatGPTWebReloginGenerationKey(auth *cliproxyauth.Auth) string {
	if auth == nil {
		return ""
	}
	credentialUID := ""
	if auth.Metadata != nil {
		credentialUID, _ = auth.Metadata["credential_uid"].(string)
		credentialUID = strings.TrimSpace(credentialUID)
	}
	if credentialUID == "" {
		if credential, err := chatgptwebauth.ParseCredential(auth.Metadata); err == nil {
			credentialUID = strings.ToLower(strings.TrimSpace(credential.Email))
		}
	}
	if credentialUID == "" {
		credentialUID = cliproxyauth.ChatGPTWebCredentialIdentity(auth)
	}
	digest := sha256.Sum256([]byte(credentialUID))
	return strings.Join([]string{
		auth.ID,
		auth.RuntimeInstanceID(),
		auth.RuntimeInstallationID(),
		fmt.Sprintf("%x", digest[:8]),
	}, ":")
}

func (e *ChatGPTWebExecutor) currentTime() time.Time {
	if e != nil && e.now != nil {
		return e.now()
	}
	return time.Now()
}

func (e *ChatGPTWebExecutor) chatGPTWebTimezone() config.ResolvedChatGPTWebTimezone {
	cfg := config.ChatGPTWebConfig{}
	if snapshot := e.configSnapshot(); snapshot != nil {
		cfg = snapshot.ChatGPTWeb
	}
	return cfg.ResolvedTimezone(e.currentTime())
}

func (e *ChatGPTWebExecutor) chatGPTWebTimezoneForClient(client *chatgptwebauth.Client) config.ResolvedChatGPTWebTimezone {
	if zone, ok := client.BrowserTimezone(); ok {
		return config.ResolvedChatGPTWebTimezone{Timezone: zone.Name, OffsetMinutes: zone.OffsetMinutes}
	}
	return e.chatGPTWebTimezone()
}

func (e *ChatGPTWebExecutor) lifecycleContext() context.Context {
	if e == nil {
		return context.Background()
	}
	e.backgroundMu.Lock()
	defer e.backgroundMu.Unlock()
	if e.lifecycleCtx == nil {
		e.lifecycleCtx, e.lifecycleCancel = context.WithCancel(context.Background())
		if e.closed {
			e.lifecycleCancel()
		}
	}
	return e.lifecycleCtx
}

func (e *ChatGPTWebExecutor) acquisitionContext() (context.Context, context.CancelFunc) {
	return e.acquisitionContextWithTimeout(chatgptwebauth.DefaultAcquisitionTimeout)
}

func (e *ChatGPTWebExecutor) acquisitionContextWithTimeout(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = chatgptwebauth.DefaultAcquisitionTimeout
	}
	return context.WithTimeout(e.lifecycleContext(), timeout)
}

func (e *ChatGPTWebExecutor) reloginAcquisitionTimeout(expected *cliproxyauth.Auth, loginProxy chatgptwebauth.LoginProxyConfig, allowAutoAPI798 bool) time.Duration {
	timeout := chatgptwebauth.DefaultAcquisitionTimeout
	if e.authService == nil || expected == nil {
		return timeout
	}
	credential, errCredential := chatgptwebauth.ParseCredential(expected.Metadata)
	if errCredential != nil {
		return timeout
	}
	input := chatgptwebauth.LoginInput{
		Credential:         credential,
		LoginProxy:         loginProxy,
		LoginProxyResolved: true,
		Relogin:            true,
		AllowAutoAPI798:    allowAutoAPI798,
	}
	if resolved := e.authService.LoginAcquisitionTimeout(input); resolved > 0 {
		return resolved
	}
	return timeout
}

func (e *ChatGPTWebExecutor) acquisitionContextWithValues(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	acquisitionCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chatgptwebauth.DefaultAcquisitionTimeout)
	stopLifecycleCancel := context.AfterFunc(e.lifecycleContext(), cancel)
	return acquisitionCtx, func() {
		stopLifecycleCancel()
		cancel()
	}
}

func (e *ChatGPTWebExecutor) proxyURLForTarget(auth *cliproxyauth.Auth, targetURL string) string {
	return chatGPTWebProxyURLForTarget(auth, targetURL, e.configSnapshot())
}

func chatGPTWebProxyURLForTarget(auth *cliproxyauth.Auth, targetURL string, cfg *config.Config) string {
	if auth != nil {
		if proxyURL := strings.TrimSpace(auth.EffectiveProxyURL()); proxyURL != "" {
			return proxyURL
		}
	}
	if cfg != nil {
		if proxyURL := strings.TrimSpace(cfg.ProxyURL); proxyURL != "" {
			return proxyURL
		}
	}
	targetURL = strings.TrimSpace(targetURL)
	if targetURL == "" {
		targetURL = chatgptwebauth.AuthBaseURL
	}
	target, errParse := url.Parse(targetURL)
	if errParse != nil {
		return ""
	}
	proxyURL, errProxy := httpproxy.FromEnvironment().ProxyFunc()(target)
	if errProxy != nil || proxyURL == nil {
		return ""
	}
	return proxyURL.String()
}

func chatGPTWebErrorCode(err error) string {
	if authError, ok := chatgptwebauth.AsAuthError(err); ok && strings.TrimSpace(authError.Code) != "" {
		return chatgptwebauth.SafeLifecycleReason(authError.Code)
	}
	var coded interface{ ChatGPTWebErrorCode() string }
	if errors.As(err, &coded) {
		return chatgptwebauth.SafeLifecycleReason(coded.ChatGPTWebErrorCode())
	}
	return "authentication_failed"
}

func firstNonNilError(values ...error) error {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

type chatGPTWebCredentialUnavailableError struct {
	cause         error
	persistUpdate bool
}

func newChatGPTWebCredentialUnavailableError(cause error, persistUpdate bool) *chatGPTWebCredentialUnavailableError {
	return &chatGPTWebCredentialUnavailableError{cause: cause, persistUpdate: persistUpdate}
}

func (e *chatGPTWebCredentialUnavailableError) Error() string {
	return "chatgpt web credential is unavailable: " + chatGPTWebErrorCode(e.cause)
}

func (e *chatGPTWebCredentialUnavailableError) Unwrap() error      { return e.cause }
func (*chatGPTWebCredentialUnavailableError) StatusCode() int      { return http.StatusServiceUnavailable }
func (*chatGPTWebCredentialUnavailableError) SkipAuthResult() bool { return true }
func (*chatGPTWebCredentialUnavailableError) RetryOtherAuth() bool { return true }
func (*chatGPTWebCredentialUnavailableError) ChatGPTWebCredentialUnavailable() bool {
	return true
}
func (e *chatGPTWebCredentialUnavailableError) PersistAuthUpdateOnError() bool {
	return e != nil && e.persistUpdate
}

type chatGPTWebProtocolUnavailableError struct{}

func newChatGPTWebProtocolUnavailableError() chatGPTWebProtocolUnavailableError {
	return chatGPTWebProtocolUnavailableError{}
}

func (chatGPTWebProtocolUnavailableError) Error() string {
	return "chatgpt web request protocol is not available"
}
func (chatGPTWebProtocolUnavailableError) StatusCode() int      { return http.StatusNotImplemented }
func (chatGPTWebProtocolUnavailableError) SkipAuthResult() bool { return true }
func (chatGPTWebProtocolUnavailableError) RetryOtherAuth() bool { return true }

func (e *ChatGPTWebExecutor) browserRegionPolicy(auth *cliproxyauth.Auth) (config.ChatGPTWebConfig, error) {
	base := config.ChatGPTWebConfig{}
	if cfg := e.configSnapshot(); cfg != nil {
		base = cfg.ChatGPTWeb
	}
	var raw any
	if auth != nil {
		raw = auth.Metadata[config.WebRegionMetadataKey]
	}
	return config.ApplyWebRegionOverride(base, raw)
}
