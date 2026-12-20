package auth

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	log "github.com/sirupsen/logrus"
)

// SessionAffinitySelector wraps another selector with session-sticky behavior.
// It extracts session ID from multiple sources and maintains session-to-auth
// mappings with automatic failover when the bound auth becomes unavailable.
type SessionAffinitySelector struct {
	bindingPrefix        string
	manualMu             sync.RWMutex
	manualHistoryVersion uint64
	fallback             Selector
	cache                *SessionCache
	failover             bool
	acrossPriorities     bool
	subagents            bool
	disableHistory       bool
	lcp                  bool
	historyMatcher       *session.HistoryMatcher
}

// SessionAffinityConfig configures the session affinity selector.
type SessionAffinityConfig struct {
	Fallback Selector
	TTL      time.Duration
	Failover *bool
	// AcrossPriorities keeps eligible bindings ahead of priority. Default: false.
	AcrossPriorities bool
	// Subagents permits explicit child/fork inheritance. Default: false.
	Subagents bool
	// UseHistory permits message hashes and LCP inference. Nil defaults to true.
	UseHistory *bool
	// LCP enables bounded shared-prefix preferences. Default: false.
	LCP bool
}

// NewSessionAffinitySelector creates a new session-aware selector.
func NewSessionAffinitySelector(fallback Selector) *SessionAffinitySelector {
	return NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: fallback,
		TTL:      time.Hour,
	})
}

// NewSessionAffinitySelectorWithConfig creates a selector with custom configuration.
func NewSessionAffinitySelectorWithConfig(cfg SessionAffinityConfig) *SessionAffinitySelector {
	if cfg.Fallback == nil {
		cfg.Fallback = &RoundRobinSelector{}
	}
	if cfg.TTL <= 0 {
		cfg.TTL = time.Hour
	}
	failover := true
	if cfg.Failover != nil {
		failover = *cfg.Failover
	}
	useHistory := cfg.UseHistory == nil || *cfg.UseHistory
	var historyMatcher *session.HistoryMatcher
	if cfg.LCP && useHistory {
		historyMatcher = session.NewHistoryMatcher(cfg.TTL)
	}
	return &SessionAffinitySelector{
		bindingPrefix:    newBindingPrefix(),
		fallback:         cfg.Fallback,
		cache:            NewSessionCache(cfg.TTL),
		failover:         failover,
		acrossPriorities: cfg.AcrossPriorities,
		subagents:        cfg.Subagents,
		disableHistory:   !useHistory,
		lcp:              cfg.LCP,
		historyMatcher:   historyMatcher,
	}
}

// Pick selects an auth with session affinity when possible.
// Priority for session ID extraction:
//  1. metadata.user_id (Claude Code format) - highest priority
//  2. X-Session-ID header
//  3. Session-Id / Session_id header (Codex)
//  4. X-Client-Request-Id header (PI)
//  5. metadata.user_id (non-Claude Code format)
//  6. conversation_id field
//  7. Explicit prompt_cache_key
//  8. Hash-based fallback from messages
//
// Note: The cache key includes provider, session ID, and model to handle cases where
// a session uses multiple models (e.g., gemini-2.5-pro and gemini-3-flash-preview)
// that may be supported by different auth credentials, and to avoid cross-provider conflicts.
func (s *SessionAffinitySelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	return s.pickWithFallback(ctx, provider, model, opts, auths, s.fallback)
}

func (s *SessionAffinitySelector) cachedAuthID(provider, model string, opts cliproxyexecutor.Options, contexts ...context.Context) string {
	if s == nil || s.cache == nil {
		return ""
	}
	var ctx context.Context
	if len(contexts) > 0 {
		ctx = contexts[0]
	}
	primaryID, fallbackID := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		return s.historyPreferredAuth(ctx, provider, model, opts)
	}
	if authID, ok := s.cache.GetAndRefresh(provider + "::" + primaryID + "::" + canonicalModelKey(model)); ok {
		return authID
	}
	if fallbackID != "" && fallbackID != primaryID {
		if authID, ok := s.cache.GetAndRefresh(provider + "::" + fallbackID + "::" + canonicalModelKey(model)); ok {
			return authID
		}
	}
	return ""
}

func (s *SessionAffinitySelector) pickWithFallback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth, fallback Selector) (*Auth, error) {
	if weighted, ok := fallback.(*WeightedRoundRobinSelector); ok {
		return s.pickWeighted(ctx, provider, model, opts, auths, weighted)
	}
	auth, bind, err := s.pickWithFallbackDeferredBinding(ctx, provider, model, opts, auths, fallback)
	if err == nil && bind != nil {
		bind()
	}
	return auth, err
}

func (s *SessionAffinitySelector) pickWithFallbackDeferredBinding(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth, fallback Selector) (*Auth, func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	if fallback == nil {
		fallback = s.fallback
	}
	if fallback == nil {
		fallback = &RoundRobinSelector{}
	}
	if _, weighted := fallback.(*WeightedRoundRobinSelector); weighted {
		auths = positiveWeightAuths(auths)
	}
	primaryID, fallbackID := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		if auth, handled, err := s.pickHistoryPreference(ctx, provider, model, opts, auths, false); handled {
			return auth, nil, err
		}
		if log.IsLevelEnabled(log.DebugLevel) {
			selectorLogEntry(ctx).Debugf("session-affinity: no session ID extracted, falling back to default selector | provider=%s model=%s", provider, model)
		}
		auth, err := fallback.Pick(ctx, provider, model, opts, auths)
		return auth, nil, err
	}

	now := time.Now()
	cacheKey := provider + "::" + primaryID + "::" + canonicalModelKey(model)
	preferred := ""
	if s.acrossPriorities {
		preferred, _ = s.cache.Get(cacheKey)
		if preferred == "" && fallbackID != "" && fallbackID != primaryID {
			preferred, _ = s.cache.Get(provider + "::" + fallbackID + "::" + canonicalModelKey(model))
		}
	}
	available, err := getAvailableAuthsForContextWithPreference(ctx, auths, provider, model, now, selectionAttemptFromMetadata(opts.Metadata), preferred)
	if err != nil {
		return nil, nil, err
	}

	if cachedAuthID, ok := s.cache.GetAndRefresh(cacheKey); ok {
		for _, auth := range available {
			if auth.ID == cachedAuthID {
				logAffinitySelection(ctx, true, primaryID, auth.ID, provider, model)
				return auth, nil, nil
			}
		}
		// Cached auth not available, reselect via fallback selector for even distribution
		if !s.failover {
			err := &Error{
				Code:       "session_bound_auth_unavailable",
				Message:    fmt.Sprintf("session is bound to unavailable auth %s", cachedAuthID),
				HTTPStatus: http.StatusServiceUnavailable,
			}
			selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, strict failover disabled | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), cachedAuthID, provider, model)
			return nil, nil, err
		}
		auth, err := fallback.Pick(ctx, provider, model, opts, available)
		if err != nil || auth == nil {
			return nil, nil, err
		}
		bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
		selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, selected fallback | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), auth.ID, provider, model)
		return auth, bind, nil
	}

	if fallbackID != "" && fallbackID != primaryID {
		fallbackKey := provider + "::" + fallbackID + "::" + canonicalModelKey(model)
		if cachedAuthID, ok := s.cache.Get(fallbackKey); ok {
			for _, auth := range available {
				if auth.ID == cachedAuthID {
					bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
					selectorLogEntry(ctx).Infof("session-affinity: fallback cache hit | session=%s fallback=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
					return auth, bind, nil
				}
			}
		}
	}

	auth, err := fallback.Pick(ctx, provider, model, opts, available)
	if err != nil || auth == nil {
		return nil, nil, err
	}
	bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
	logAffinitySelection(ctx, false, primaryID, auth.ID, provider, model)
	return auth, bind, nil
}

func (s *SessionAffinitySelector) pickWithPreparedFallback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, available []*Auth, pickFallback func() (*Auth, error)) (*Auth, error) {
	auth, bind, err := s.pickWithPreparedFallbackDeferredBinding(ctx, provider, model, opts, available, pickFallback)
	if err == nil && bind != nil {
		bind()
	}
	return auth, err
}

func (s *SessionAffinitySelector) pickWithPreparedFallbackDeferredBinding(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, available []*Auth, pickFallback func() (*Auth, error)) (*Auth, func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	if pickFallback == nil {
		return nil, nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	primaryID, fallbackID := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		if auth, handled, err := s.pickHistoryPreference(ctx, provider, model, opts, available, true); handled {
			return auth, nil, err
		}
		if log.IsLevelEnabled(log.DebugLevel) {
			selectorLogEntry(ctx).Debugf("session-affinity: no session ID extracted, falling back to default selector | provider=%s model=%s", provider, model)
		}
		auth, err := pickFallback()
		return auth, nil, err
	}

	cacheKey := provider + "::" + primaryID + "::" + canonicalModelKey(model)
	if cachedAuthID, ok := s.cache.GetAndRefresh(cacheKey); ok {
		for _, auth := range available {
			if auth.ID == cachedAuthID {
				logAffinitySelection(ctx, true, primaryID, auth.ID, provider, model)
				return auth, nil, nil
			}
		}
		if !s.failover {
			err := &Error{
				Code:       "session_bound_auth_unavailable",
				Message:    fmt.Sprintf("session is bound to unavailable auth %s", cachedAuthID),
				HTTPStatus: http.StatusServiceUnavailable,
			}
			selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, strict failover disabled | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), cachedAuthID, provider, model)
			return nil, nil, err
		}
		auth, err := pickFallback()
		if err != nil || auth == nil {
			return nil, nil, err
		}
		bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
		selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, selected fallback | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), auth.ID, provider, model)
		return auth, bind, nil
	}

	if fallbackID != "" && fallbackID != primaryID {
		fallbackKey := provider + "::" + fallbackID + "::" + canonicalModelKey(model)
		if cachedAuthID, ok := s.cache.Get(fallbackKey); ok {
			for _, auth := range available {
				if auth.ID == cachedAuthID {
					bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
					selectorLogEntry(ctx).Infof("session-affinity: fallback cache hit | session=%s fallback=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
					return auth, bind, nil
				}
			}
		}
	}

	auth, err := pickFallback()
	if err != nil || auth == nil {
		return nil, nil, err
	}
	bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
	logAffinitySelection(ctx, false, primaryID, auth.ID, provider, model)
	return auth, bind, nil
}

func (s *SessionAffinitySelector) deferSelectionBinding(cacheKey, authID string, opts cliproxyexecutor.Options) func() {
	if s == nil || s.cache == nil || cacheKey == "" || authID == "" {
		return nil
	}
	if snapshot := sessionBindingSnapshotFromOptions(opts, s.cache); snapshot != nil && snapshot.key == cacheKey {
		return func() { snapshot.bind(authID) }
	}
	return func() {
		s.cache.Set(cacheKey, authID)
	}
}

// BindSession records the successful auth for the extracted session ID.
func (s *SessionAffinitySelector) BindSession(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string) {
	s.BindSessionWithRollback(ctx, provider, model, opts, authID)
}

// BindSessionWithRollback records a binding and returns a conditional rollback
// for callers that detect auth retirement after the bind completes.
func (s *SessionAffinitySelector) BindSessionWithRollback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string) func() {
	if s == nil || s.cache == nil || authID == "" {
		return nil
	}
	if snapshot := sessionBindingSnapshotFromOptions(opts, s.cache); snapshot != nil && snapshot.provider == provider && snapshot.model == canonicalModelKey(model) {
		mutation := snapshot.bind(authID)
		return func() { s.cache.rollback(snapshot.key, mutation) }
	}
	entry := selectorLogEntry(ctx)
	primaryID, _ := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		if namespace, history, ok := s.historyRequest(ctx, provider, model, opts); ok {
			s.manualMu.RLock()
			defer s.manualMu.RUnlock()
			if capture, ok := opts.Metadata[affinityIdentityMetadataKey].(affinityRequestIdentity); ok && capture.manualHistoryVersion != s.manualHistoryVersion {
				return nil
			}
			if turn := cliproxyexecutor.WebsocketTurnFromContext(ctx); turn != nil {
				if turn.Affinity.Load().Revoked() {
					return nil
				}
				rollback, signal := s.historyMatcher.BindSocket(namespace, *history, authID)
				if signal != nil {
					turn.Affinity.Store(signal)
				}
				return rollback
			}
			return s.historyMatcher.BindWithRollback(namespace, *history, authID)
		}
		return nil
	}
	cacheKey := provider + "::" + primaryID + "::" + canonicalModelKey(model)
	mutation := s.cache.setWithRollback(cacheKey, authID)
	entry.Infof("session-affinity: bound on success | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), authID, provider, model)
	return func() {
		s.cache.rollback(cacheKey, mutation)
	}
}

func (s *SessionAffinitySelector) bindSessionWithRollback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string) func() {
	return s.BindSessionWithRollback(ctx, provider, model, opts, authID)
}

// Successful lookup traces can dominate console I/O at high request rates.
// Keep them under debug in commercial mode. Failovers remain at info.
func logAffinitySelection(ctx context.Context, hit bool, session, authID, provider, model string) {
	level := log.InfoLevel
	if policy := routingPolicyFromContext(ctx); policy != nil && policy.commercialMode {
		level = log.DebugLevel
	}
	if log.IsLevelEnabled(level) {
		event := "cache hit"
		if !hit {
			event = "cache miss, selected auth"
		}
		selectorLogEntry(ctx).Logf(level, "session-affinity: %s | session=%s auth=%s provider=%s model=%s", event, truncateSessionID(session), authID, provider, model)
	}
}

func selectorLogEntry(ctx context.Context) *log.Entry {
	if ctx == nil {
		return log.NewEntry(log.StandardLogger())
	}
	if reqID := logging.GetRequestID(ctx); reqID != "" {
		return log.WithField("request_id", reqID)
	}
	return log.NewEntry(log.StandardLogger())
}

// truncateSessionID returns a stable diagnostic digest. A session identity can
// equal the caller's cache key, including short values that truncation exposed.
func truncateSessionID(id string) string {
	if id == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(id))
	return fmt.Sprintf("sha256:%x", digest[:8])
}

// Stop releases resources held by the selector.
func (s *SessionAffinitySelector) Stop() {
	if s.cache != nil {
		s.cache.Stop()
	}
}

// InvalidateAuth removes all session bindings for a specific auth.
// Called when an auth becomes rate-limited or unavailable.
func (s *SessionAffinitySelector) InvalidateAuth(authID string) {
	if s.cache != nil {
		s.cache.InvalidateAuth(authID)
	}
	if s.historyMatcher != nil {
		s.historyMatcher.InvalidateAuth(authID)
	}
}
