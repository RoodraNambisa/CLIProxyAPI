package management

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	// oauthSessionTTL must cover device-code flows such as xAI.
	oauthSessionTTL     = 30 * time.Minute
	maxOAuthStateLength = 128

	oauthSessionPhasePending = iota
	oauthSessionPhaseSaving
	oauthSessionPhaseComplete
)

const oauthSessionCancelledStatus = "Authentication cancelled"

var (
	errInvalidOAuthState      = errors.New("invalid oauth state")
	errUnsupportedOAuthFlow   = errors.New("unsupported oauth provider")
	errRetiredGeminiCLIOAuth  = errors.New("Gemini CLI OAuth is no longer supported")
	errOAuthSessionNotPending = errors.New("oauth session is not pending")
)

type oauthSession struct {
	Provider          string
	Status            string
	Phase             int
	CreatedAt         time.Time
	ExpiresAt         time.Time
	cancel            context.CancelFunc
	workerDone        <-chan struct{}
	owner             context.Context
	unwatch           func() bool
	callback          chan oauthCallback
	callbackSubmitted bool
	retired           <-chan struct{}
	recovery          *codexRecoveryResult
}

// A provider may have a shorter exchange window than the polling status TTL.
// Observe the worker's cancellation while holding the same lock that admits a
// save, even if the worker has not yet returned to its deferred cleanup.
func (s *oauthSession) expired(now time.Time) bool {
	if !s.ExpiresAt.IsZero() && !now.Before(s.ExpiresAt) {
		return true
	}
	select {
	case <-s.workerDone:
		return true
	default:
		return false
	}
}

func (s *oauthSession) releaseOwner() {
	if s.unwatch != nil {
		s.unwatch()
		s.unwatch = nil
	}
	s.owner = nil
	s.workerDone = nil
}

func (s *oauthSession) stopLogin() {
	s.releaseOwner()
	s.callback = nil
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
}

type oauthSessionStore struct {
	forwarders callbackForwarders
	receipts   loginReceipts
	xai        xaiPendingLogins
	closed     bool
	mu         sync.RWMutex
	ttl        time.Duration
	nextSweep  time.Time
	sessions   map[string]oauthSession
}

// Always validate the addressed session. Reclaim idle siblings at most
// once per minute during activity, without a timer or a worker per store.
func (s *oauthSessionStore) sessionLocked(state string, now time.Time) (oauthSession, bool) {
	if len(s.sessions) != 0 && !s.nextSweep.After(now) {
		s.nextSweep = now.Add(min(s.ttl, time.Minute))
		for key, other := range s.sessions {
			if key != state {
				s.expireLocked(key, other, now)
			}
		}
	}
	session, ok := s.sessions[state]
	if ok && s.expireLocked(state, session, now) {
		session, ok = s.sessions[state]
	}
	return session, ok
}

// Return whether the entry was replaced or removed. A commit already in
// progress must be allowed to publish its outcome even after the original TTL.
func (s *oauthSessionStore) expireLocked(state string, session oauthSession, now time.Time) bool {
	if session.Phase == oauthSessionPhaseSaving {
		return false
	}
	if session.owner != nil && session.owner.Err() != nil {
		s.ownerChangedLocked(state, session, now)
		return true
	}
	if !session.expired(now) {
		return false
	}
	session.stopLogin()
	if session.Status == "" && session.Phase == oauthSessionPhasePending {
		session.Status = "OAuth login expired"
		session.ExpiresAt = now.Add(s.ttl)
		s.sessions[state] = session
	} else {
		delete(s.sessions, state)
	}
	return true
}

func (s *oauthSessionStore) registerPending(ctx context.Context, state, provider string, cancel context.CancelFunc, owner context.Context) bool {
	state = strings.TrimSpace(state)
	provider = strings.ToLower(strings.TrimSpace(provider))
	if state == "" || provider == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	if s.closed || ctx.Err() != nil {
		if cancel != nil {
			cancel()
		}
		return false
	}
	if s.sessions == nil {
		s.sessions = make(map[string]oauthSession)
	}
	if s.ttl <= 0 {
		s.ttl = oauthSessionTTL
	}
	if _, exists := s.sessionLocked(state, now); exists {
		return false
	}
	session := oauthSession{
		cancel:     cancel,
		workerDone: ctx.Done(),
		Provider:   provider,
		Status:     "",
		Phase:      oauthSessionPhasePending,
		CreatedAt:  now,
		ExpiresAt:  now.Add(s.ttl),
	}
	switch provider {
	case "codex", "anthropic", "devin", "antigravity", "google-ultra":
		session.callback = make(chan oauthCallback, 1)
	}
	if owner != nil {
		if owner.Err() != nil {
			return false
		}
		session.owner = owner
		session.unwatch = context.AfterFunc(owner, func() { s.retireOwner(state, owner) })
	}
	s.receipts.forget(state)
	s.sessions[state] = session
	return true
}

func (s *oauthSessionStore) retireOwner(state string, owner context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if session, ok := s.sessions[state]; ok && session.owner == owner {
		s.ownerChangedLocked(state, session, time.Now())
	}
}

func (s *oauthSessionStore) ownerChangedLocked(state string, session oauthSession, now time.Time) {
	if session.Provider != "codex" {
		s.cancelLocked(state, session, now)
		return
	}
	session.stopLogin()
	session.Status = errCodexRecoveryChanged.message
	session.recovery = &codexRecoveryResult{failure: errCodexRecoveryChanged}
	session.Phase = oauthSessionPhaseComplete
	session.ExpiresAt = now.Add(s.ttl)
	s.sessions[state] = session
}

// Ordinary Codex clients post a callback and then poll for a credential
// conflict. Acknowledge once without forwarding or retaining the stale code.
func (s *oauthSessionStore) acknowledgeRetiredLogin(state string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	session, ok := s.sessionLocked(state, time.Now())
	if !ok || session.Provider != "codex" || isCodexRecoveryState(state) || session.callbackSubmitted || session.recovery == nil || session.recovery.failure != errCodexRecoveryChanged {
		return false
	}
	session.callbackSubmitted = true
	s.sessions[state] = session
	return true
}

func (s *oauthSessionStore) SetError(state, message string) {
	state = strings.TrimSpace(state)
	message = strings.TrimSpace(message)
	if state == "" {
		return
	}
	if message == "" {
		message = "Authentication failed"
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	session, ok := s.sessionLocked(state, now)
	if !ok {
		return
	}
	if session.Status != "" || session.Phase == oauthSessionPhaseComplete {
		return
	}
	session.stopLogin()
	session.Status = message
	session.Phase = oauthSessionPhaseComplete
	session.ExpiresAt = now.Add(s.ttl)
	s.sessions[state] = session
}

func (s *oauthSessionStore) Complete(state string) {
	state = strings.TrimSpace(state)
	if state == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	session, ok := s.sessionLocked(state, now)
	if !ok || session.Status != "" {
		return
	}
	if session.Phase == oauthSessionPhaseSaving {
		s.receipts.record(state, loginReceipt{until: now.Add(s.ttl), retired: session.retired})
	}
	session.stopLogin()
	delete(s.sessions, state)
}

func (s *oauthSessionStore) Get(state string) (oauthSession, bool) {
	return s.lookupSession(state, false)
}

// Look up both kinds of evidence atomically. Callback and cancellation
// handlers cannot address an already completed login.
func (s *oauthSessionStore) lookupSession(state string, includeSaved bool) (oauthSession, bool) {
	state = strings.TrimSpace(state)
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	session, ok := s.sessionLocked(state, now)
	if !ok && includeSaved && s.receipts.has(state, now) {
		return oauthSession{Phase: oauthSessionPhaseComplete}, true
	}
	return session, ok
}

func (s *oauthSessionStore) IsPending(state, provider string) bool {
	state = strings.TrimSpace(state)
	provider = strings.ToLower(strings.TrimSpace(provider))
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	session, ok := s.sessionLocked(state, now)
	if !ok {
		return false
	}
	if session.Status != "" || session.Phase != oauthSessionPhasePending {
		return false
	}
	if provider == "" {
		return true
	}
	return strings.EqualFold(session.Provider, provider)
}

func (s *oauthSessionStore) BeginSave(state, provider string) bool {
	state = strings.TrimSpace(state)
	provider = strings.ToLower(strings.TrimSpace(provider))
	if state == "" || provider == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	session, ok := s.sessionLocked(state, now)
	if !ok || session.Status != "" || session.Phase != oauthSessionPhasePending || !strings.EqualFold(session.Provider, provider) {
		return false
	}
	if session.owner != nil {
		session.retired = session.owner.Done()
	}
	session.releaseOwner()
	session.cancel = nil
	session.callback = nil
	session.Phase = oauthSessionPhaseSaving
	s.sessions[state] = session
	return true
}

// Cancel retains a terminal state so status polling cannot report false success.
func (s *oauthSessionStore) Cancel(state string) bool {
	state = strings.TrimSpace(state)
	if state == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	session, ok := s.sessionLocked(state, now)
	return ok && s.cancelLocked(state, session, now)
}

func (s *oauthSessionStore) cancelLocked(state string, session oauthSession, now time.Time) bool {
	if session.Status != "" || session.Phase != oauthSessionPhasePending {
		return false
	}
	session.stopLogin()
	session.Status = oauthSessionCancelledStatus
	session.ExpiresAt = now.Add(s.ttl)
	s.sessions[state] = session
	return true
}

func (s *oauthSessionStore) lookup(state string) (provider, status string, ok bool) {
	session, ok := s.Get(state)
	return session.Provider, session.Status, ok
}

func (s *oauthSessionStore) beginSave(state, provider string) error {
	if s.BeginSave(state, provider) {
		return nil
	}
	return errOAuthSessionNotPending
}

func oauthSessionErrorWithCause(message string, cause error) string {
	message = strings.TrimSpace(message)
	if message == "" {
		message = "Authentication failed"
	}
	if cause == nil {
		return message
	}
	detail := strings.TrimSpace(cause.Error())
	if detail == "" {
		return message
	}
	return message + ": " + detail
}

func ValidateOAuthState(state string) error {
	trimmed := strings.TrimSpace(state)
	if trimmed == "" {
		return fmt.Errorf("%w: empty", errInvalidOAuthState)
	}
	if len(trimmed) > maxOAuthStateLength {
		return fmt.Errorf("%w: too long", errInvalidOAuthState)
	}
	if strings.Contains(trimmed, "/") || strings.Contains(trimmed, "\\") {
		return fmt.Errorf("%w: contains path separator", errInvalidOAuthState)
	}
	if strings.Contains(trimmed, "..") {
		return fmt.Errorf("%w: contains '..'", errInvalidOAuthState)
	}
	for _, r := range trimmed {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '-' || r == '_' || r == '.':
		default:
			return fmt.Errorf("%w: invalid character", errInvalidOAuthState)
		}
	}
	return nil
}

func NormalizeOAuthProvider(provider string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "anthropic", "claude":
		return "anthropic", nil
	case "codex", "openai":
		return "codex", nil
	case "gemini", "google", "gemini-cli":
		return "", errRetiredGeminiCLIOAuth
	case "google-ultra":
		return "google-ultra", nil
	case "antigravity", "anti-gravity":
		return "antigravity", nil
	case "devin", "cognition":
		return "devin", nil
	case "xai", "x-ai", "x.ai", "grok":
		return "xai", nil
	default:
		return "", errUnsupportedOAuthFlow
	}
}

func (s *oauthSessionStore) cancelPending(shutdown bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = s.closed || shutdown
	for state, session := range s.sessions {
		// Recovery compares its exact installation before exchanging the code
		// and reports a target conflict to the caller. Keep that status contract.
		if !shutdown && isCodexRecoveryState(state) && session.Provider == "codex" {
			continue
		}
		if session.Phase != oauthSessionPhasePending || session.Status != "" {
			continue
		}
		session.stopLogin()
		session.Status = oauthSessionCancelledStatus
		s.sessions[state] = session
	}
}

// SubmitOAuthCallback accepts callbacks only for this server's pending flow.
func (h *Handler) SubmitOAuthCallback(provider, state, code, message string) (string, error) {
	cfg := h.currentConfig()
	if cfg == nil {
		return "", errOAuthSessionNotPending
	}
	return "", h.oauth.submitCallback(provider, state, code, message)
}
