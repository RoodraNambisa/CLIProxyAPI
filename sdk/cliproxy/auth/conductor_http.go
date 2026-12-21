package auth

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	log "github.com/sirupsen/logrus"
)

func (m *Manager) executorFor(provider string) ProviderExecutor {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.executors[provider]
}

// roundTripperContextKey is an unexported context key type to avoid collisions.
type roundTripperContextKey struct{}

// roundTripperFor retrieves an HTTP RoundTripper for the given auth if a provider is registered.
func (m *Manager) roundTripperFor(auth *Auth) http.RoundTripper {
	m.rtProviderMu.RLock()
	defer m.rtProviderMu.RUnlock()
	if m.rtProviderClosed || !m.authInstallationCurrent(auth) {
		return nil
	}
	m.mu.RLock()
	p := m.rtProvider
	m.mu.RUnlock()
	if p == nil || auth == nil {
		return nil
	}
	return p.RoundTripperFor(auth)
}

func (m *Manager) evictRoundTripperForAuth(authID string) {
	m.rtProviderMu.Lock()
	defer m.rtProviderMu.Unlock()
	m.mu.RLock()
	provider := m.rtProvider
	m.mu.RUnlock()
	if evicter, ok := provider.(interface{ EvictAuth(string) }); ok && evicter != nil {
		evicter.EvictAuth(authID)
	}
}

func (m *Manager) closeRoundTripperProvider() {
	m.rtProviderMu.Lock()
	defer m.rtProviderMu.Unlock()
	if m.rtProviderClosed {
		return
	}
	m.rtProviderClosed = true
	m.mu.RLock()
	provider := m.rtProvider
	m.mu.RUnlock()
	if closer, ok := provider.(interface{ CloseIdleConnections() }); ok && closer != nil {
		closer.CloseIdleConnections()
	}
}

// RoundTripperProvider defines a minimal provider of per-auth HTTP transports.
type RoundTripperProvider interface {
	RoundTripperFor(auth *Auth) http.RoundTripper
}

// RequestPreparer is an optional interface that provider executors can implement
// to mutate outbound HTTP requests with provider credentials.
type RequestPreparer interface {
	PrepareRequest(req *http.Request, auth *Auth) error
}

func executorKeyFromAuth(auth *Auth) string {
	if auth == nil {
		return ""
	}
	if auth.Attributes != nil {
		providerKey := strings.TrimSpace(auth.Attributes["provider_key"])
		compatName := strings.TrimSpace(auth.Attributes["compat_name"])
		if compatName != "" {
			if providerKey == "" {
				providerKey = compatName
			}
			return strings.ToLower(providerKey)
		}
	}
	return strings.ToLower(strings.TrimSpace(auth.Provider))
}

// logEntryWithRequestID returns a logrus entry with request_id field if available in context.
func logEntryWithRequestID(ctx context.Context) *log.Entry {
	if ctx == nil {
		return log.NewEntry(log.StandardLogger())
	}
	if reqID := logging.GetRequestID(ctx); reqID != "" {
		return log.WithField("request_id", reqID)
	}
	return log.NewEntry(log.StandardLogger())
}

func debugLogAuthSelection(entry *log.Entry, auth *Auth, provider string, model string) {
	if !log.IsLevelEnabled(log.DebugLevel) {
		return
	}
	if entry == nil || auth == nil {
		return
	}
	accountType, accountInfo := auth.AccountInfo()
	proxyInfo := auth.ProxyInfo()
	suffix := ""
	if proxyInfo != "" {
		suffix = " " + proxyInfo
	}
	switch accountType {
	case "api_key":
		entry.Debugf("Use API key %s for model %s%s", util.HideAPIKey(accountInfo), model, suffix)
	case "oauth":
		ident := formatOauthIdentity(auth, provider, accountInfo)
		entry.Debugf("Use OAuth %s for model %s%s", ident, model, suffix)
	}
}

func formatOauthIdentity(auth *Auth, provider string, accountInfo string) string {
	if auth == nil {
		return ""
	}
	// Prefer the auth's provider when available.
	providerName := strings.TrimSpace(auth.Provider)
	if providerName == "" {
		providerName = strings.TrimSpace(provider)
	}
	// Only log the basename to avoid leaking host paths.
	// FileName may be unset for some auth backends; fall back to ID.
	authFile := strings.TrimSpace(auth.FileName)
	if authFile == "" {
		authFile = strings.TrimSpace(auth.ID)
	}
	if authFile != "" {
		authFile = filepath.Base(authFile)
	}
	parts := make([]string, 0, 3)
	if providerName != "" {
		parts = append(parts, "provider="+providerName)
	}
	if authFile != "" {
		parts = append(parts, "auth_file="+authFile)
	}
	if len(parts) == 0 {
		return accountInfo
	}
	return strings.Join(parts, " ")
}

func (m *Manager) beginCurrentAuthExecution(ctx context.Context, auth *Auth, executor ProviderExecutor) (context.Context, func() bool, bool) {
	if m == nil {
		return ctx, func() bool { return false }, false
	}
	m.mu.RLock()
	current := m.credentials.get(auth.ID)
	managedInstance := current != nil || auth.instanceID != ""
	if managedInstance && (current == nil || current.instanceID != auth.instanceID || current.instanceState != auth.instanceState || m.authExecutionBlockedLocked(ctx, current)) {
		m.mu.RUnlock()
		return ctx, func() bool { return true }, false
	}
	auth.bindExecutorOwner(executor)
	runtimeCtx, releaseExecution, active := auth.BeginRuntimeExecution(ctx)
	m.mu.RUnlock()
	return runtimeCtx, releaseExecution, active
}

// InjectCredentials delegates per-provider HTTP request preparation when supported.
// If the registered executor for the auth provider implements RequestPreparer,
// it will be invoked to modify the request (e.g., add headers).
func (m *Manager) InjectCredentials(req *http.Request, authID string) error {
	if req == nil {
		return &Error{Code: "invalid_request", Message: "http request is nil"}
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return &Error{Code: "auth_not_found", Message: "auth id is empty"}
	}
	m.mu.RLock()
	a := m.credentials.get(authID)
	var exec ProviderExecutor
	if a != nil {
		exec = m.executors[executorKeyFromAuth(a)]
	}
	m.mu.RUnlock()
	if a == nil {
		return &Error{Code: "auth_not_found", Message: "auth not found: " + authID}
	}
	if a.RuntimeInstanceRetired() {
		return runtimeAuthInstanceRetiredError()
	}
	if exec == nil {
		return &Error{Code: "provider_not_found", Message: "executor not registered for provider: " + executorKeyFromAuth(a)}
	}
	if p, ok := exec.(RequestPreparer); ok && p != nil {
		requestCtx := req.Context()
		runtimeCtx, releaseExecution, active := m.beginCurrentAuthExecution(requestCtx, a, exec)
		if !active {
			return runtimeAuthInstanceRetiredError()
		}
		*req = *req.WithContext(runtimeCtx)
		errPrepare := p.PrepareRequest(req, a)
		retiredDuringPreparation := releaseExecution()
		*req = *req.WithContext(requestCtx)
		if retiredDuringPreparation {
			return runtimeAuthInstanceRetiredError()
		}
		return errPrepare
	}
	return nil
}

// PrepareHttpRequest injects provider credentials into the supplied HTTP request.
func (m *Manager) PrepareHttpRequest(ctx context.Context, auth *Auth, req *http.Request) error {
	if m == nil {
		return &Error{Code: "provider_not_found", Message: "manager is nil"}
	}
	if auth == nil {
		return &Error{Code: "auth_not_found", Message: "auth is nil"}
	}
	if req == nil {
		return &Error{Code: "invalid_request", Message: "http request is nil"}
	}
	if IsRetiredGeminiCLIAuth(auth) {
		WarnRetiredGeminiCLIAuthIgnored()
		return retiredGeminiCLIAuthError()
	}
	if auth.RuntimeInstanceRetired() {
		return runtimeAuthInstanceRetiredError()
	}
	providerKey := executorKeyFromAuth(auth)
	if providerKey == "" {
		return &Error{Code: "provider_not_found", Message: "auth provider is empty"}
	}
	exec := m.executorFor(providerKey)
	if exec == nil {
		return &Error{Code: "provider_not_found", Message: "executor not registered for provider: " + providerKey}
	}
	preparer, ok := exec.(RequestPreparer)
	if !ok || preparer == nil {
		return &Error{Code: "not_supported", Message: "executor does not support http request preparation"}
	}
	requestCtx := req.Context()
	if ctx == nil {
		ctx = requestCtx
	}
	runtimeCtx, releaseExecution, active := m.beginCurrentAuthExecution(ctx, auth, exec)
	if !active {
		return runtimeAuthInstanceRetiredError()
	}
	*req = *req.WithContext(runtimeCtx)
	errPrepare := preparer.PrepareRequest(req, auth)
	retiredDuringPreparation := releaseExecution()
	*req = *req.WithContext(ctx)
	if retiredDuringPreparation {
		return runtimeAuthInstanceRetiredError()
	}
	return errPrepare
}

// NewHttpRequest constructs a new HTTP request and injects provider credentials into it.
func (m *Manager) NewHttpRequest(ctx context.Context, auth *Auth, method, targetURL string, body []byte, headers http.Header) (*http.Request, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	method = strings.TrimSpace(method)
	if method == "" {
		method = http.MethodGet
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, targetURL, reader)
	if err != nil {
		return nil, err
	}
	if headers != nil {
		httpReq.Header = headers.Clone()
	}
	if errPrepare := m.PrepareHttpRequest(ctx, auth, httpReq); errPrepare != nil {
		return nil, errPrepare
	}
	return httpReq, nil
}

// HttpRequest injects provider credentials into the supplied HTTP request and executes it.
func (m *Manager) HttpRequest(ctx context.Context, auth *Auth, req *http.Request) (*http.Response, error) {
	if m == nil {
		return nil, &Error{Code: "provider_not_found", Message: "manager is nil"}
	}
	if auth == nil {
		return nil, &Error{Code: "auth_not_found", Message: "auth is nil"}
	}
	if req == nil {
		return nil, &Error{Code: "invalid_request", Message: "http request is nil"}
	}
	if IsRetiredGeminiCLIAuth(auth) {
		WarnRetiredGeminiCLIAuthIgnored()
		return nil, retiredGeminiCLIAuthError()
	}
	providerKey := executorKeyFromAuth(auth)
	if providerKey == "" {
		return nil, &Error{Code: "provider_not_found", Message: "auth provider is empty"}
	}
	exec := m.executorFor(providerKey)
	if exec == nil {
		return nil, &Error{Code: "provider_not_found", Message: "executor not registered for provider: " + providerKey}
	}
	if ctx == nil {
		ctx = req.Context()
	}
	resolvedAuth, errProxy := m.ResolveProxyAuth(ctx, auth)
	if errProxy != nil {
		return nil, errProxy
	}
	auth = resolvedAuth
	runtimeCtx, releaseExecution, active := m.beginCurrentAuthExecution(ctx, auth, exec)
	if !active {
		return nil, runtimeAuthInstanceRetiredError()
	}
	httpReq := req.WithContext(runtimeCtx)
	resp, errRequest := exec.HttpRequest(runtimeCtx, auth, httpReq)
	if errRequest != nil || resp == nil || resp.Body == nil {
		errRequest = m.reportProxyFailure(runtimeCtx, auth, errRequest)
		retiredDuringExecution := releaseExecution()
		if retiredDuringExecution || runtimeAuthInstanceRetiredContext(runtimeCtx) {
			return resp, runtimeAuthInstanceRetiredError()
		}
		return resp, errRequest
	}
	resp.Body = &runtimeExecutionResponseBody{ReadCloser: resp.Body, release: releaseExecution}
	return resp, nil
}
