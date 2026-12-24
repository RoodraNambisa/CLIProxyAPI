package auth

import (
	"context"
	"net/http"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func (m *Manager) strictSessionAffinityForRequest(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) bool {
	if m == nil || authenticatedModelTarget(ctx, opts) != "" {
		return false
	}
	if guard := requestRebindGuard(opts); guard != nil && guard.never {
		return true
	}
	if policy := m.selectionPolicy(ctx); policy == nil || !policy.strictAffinity {
		return false
	}
	if captured, ok := opts.Metadata[basicAffinityIdentityMetadataKey].(basicAffinityIdentity); ok && captured.selector == m.selectorForContext(ctx) {
		return captured.primary != ""
	}
	if selector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector); ok && selector != nil && (selector.subagents || selector.lcp) {
		primary, _ := selector.sessionIDs(ctx, opts)
		if primary != "" {
			return true
		}
		_, _, hasHistory := selector.historyRequest(ctx, "", req.Model, opts)
		return hasHistory
	}
	payload := opts.OriginalRequest
	if len(payload) == 0 {
		payload = req.Payload
	}
	return SessionIDFromContext(ctx, opts.Headers, payload, opts.Metadata) != ""
}

type sessionAffinityBinder interface {
	BindSession(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string)
}

// SessionAffinityTransactionalBinder lets external selectors roll back a
// binding if the selected auth instance retires during BindSession.
type SessionAffinityTransactionalBinder interface {
	BindSessionWithRollback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string) func()
}

type sessionAffinityInvalidator interface {
	InvalidateAuth(authID string)
}

func (m *Manager) bindSessionAffinity(ctx context.Context, providers []string, routeModel string, opts cliproxyexecutor.Options, auth *Auth) {
	if cliproxyexecutor.SingleAttempt(ctx) {
		return
	}
	if m == nil || auth == nil || auth.ID == "" {
		return
	}
	m.mu.RLock()
	current := m.credentials.get(auth.ID)
	if current == nil || current.instanceID != auth.instanceID || m.credentials.selectionBlockedLocked(auth.ID) {
		m.mu.RUnlock()
		return
	}
	if guard := requestRebindGuard(opts); guard != nil && guard.keepOriginal(auth.ID) {
		m.mu.RUnlock()
		return
	}
	selector := m.selectorForContext(ctx)
	binder, ok := selector.(sessionAffinityBinder)
	m.mu.RUnlock()
	if !ok || binder == nil {
		return
	}
	providerKey := affinityProviderKey(providers)
	if providerKey == "" {
		return
	}
	selectionModel := selectionArgForSelector(selector, routeModel)
	var rollback func()
	if transactionalBinder, okTransactional := selector.(SessionAffinityTransactionalBinder); okTransactional && transactionalBinder != nil {
		rollback = transactionalBinder.BindSessionWithRollback(ctx, providerKey, selectionModel, opts, auth.ID)
	} else {
		binder.BindSession(ctx, providerKey, selectionModel, opts, auth.ID)
	}
	m.mu.RLock()
	current = m.credentials.get(auth.ID)
	stillCurrent := current != nil && current.instanceID == auth.instanceID && !m.credentials.selectionBlockedLocked(auth.ID)
	m.mu.RUnlock()
	if !stillCurrent {
		if rollback != nil {
			rollback()
		} else if invalidator, okInvalidator := selector.(sessionAffinityInvalidator); okInvalidator && invalidator != nil {
			invalidator.InvalidateAuth(auth.ID)
		}
	}
}

func affinityProviderKey(providers []string) string {
	normalized := normalizeProviderKeys(providers)
	if len(normalized) == 0 {
		return ""
	}
	if len(normalized) == 1 {
		return normalized[0]
	}
	return "mixed"
}

func sessionAffinityFailoverEnabled(cfg *internalconfig.Config) bool {
	if cfg == nil || cfg.Routing.SessionAffinityFailover == nil {
		return true
	}
	return *cfg.Routing.SessionAffinityFailover
}

func newStrictSessionAffinityError(message string) *Error {
	return &Error{
		Code:       "session_bound_auth_unavailable",
		Message:    message,
		HTTPStatus: http.StatusServiceUnavailable,
	}
}
