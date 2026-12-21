package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	callback          chan oauthCallbackFilePayload
	callbackSubmitted bool
	recovery          *codexRecoveryResult
}

func (s *oauthSession) stopLogin() {
	s.callback = nil
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
}

type oauthSessionStore struct {
	xai      xaiPendingLogins
	closed   bool
	mu       sync.RWMutex
	ttl      time.Duration
	sessions map[string]oauthSession
}

func (s *oauthSessionStore) purgeExpiredLocked(now time.Time) {
	for state, session := range s.sessions {
		if !session.ExpiresAt.IsZero() && now.After(session.ExpiresAt) {
			session.stopLogin()
			delete(s.sessions, state)
		}
	}
}

func (s *oauthSessionStore) register(state, provider string, cancel context.CancelFunc) {
	state = strings.TrimSpace(state)
	provider = strings.ToLower(strings.TrimSpace(provider))
	if state == "" || provider == "" {
		return
	}
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(now)
	if s.closed {
		if cancel != nil {
			cancel()
		}
		return
	}
	if s.sessions == nil {
		s.sessions = make(map[string]oauthSession)
	}
	if s.ttl <= 0 {
		s.ttl = oauthSessionTTL
	}
	if old, ok := s.sessions[state]; ok {
		old.stopLogin()
	}
	session := oauthSession{
		cancel:    cancel,
		Provider:  provider,
		Status:    "",
		Phase:     oauthSessionPhasePending,
		CreatedAt: now,
		ExpiresAt: now.Add(s.ttl),
	}
	if provider == "codex" && isCodexRecoveryState(state) {
		session.callback = make(chan oauthCallbackFilePayload, 1)
	}
	s.sessions[state] = session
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
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(now)
	session, ok := s.sessions[state]
	if !ok {
		return
	}
	if session.Status != "" || session.Phase == oauthSessionPhaseComplete {
		return
	}
	session.stopLogin()
	session.Status = message
	session.ExpiresAt = now.Add(s.ttl)
	s.sessions[state] = session
}

func (s *oauthSessionStore) Complete(state string) {
	state = strings.TrimSpace(state)
	if state == "" {
		return
	}
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(now)
	session := s.sessions[state]
	session.stopLogin()
	delete(s.sessions, state)
}

func (s *oauthSessionStore) Get(state string) (oauthSession, bool) {
	state = strings.TrimSpace(state)
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(now)
	session, ok := s.sessions[state]
	return session, ok
}

func (s *oauthSessionStore) IsPending(state, provider string) bool {
	state = strings.TrimSpace(state)
	provider = strings.ToLower(strings.TrimSpace(provider))
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(now)
	session, ok := s.sessions[state]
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
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(now)
	session, ok := s.sessions[state]
	if !ok || session.Status != "" || session.Phase != oauthSessionPhasePending || !strings.EqualFold(session.Provider, provider) {
		return false
	}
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
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.purgeExpiredLocked(now)
	session, ok := s.sessions[state]
	if !ok || session.Status != "" || session.Phase != oauthSessionPhasePending {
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

type oauthCallbackFilePayload struct {
	Code  string `json:"code"`
	State string `json:"state"`
	Error string `json:"error"`
}

func (s *oauthSessionStore) writeCallback(authDir, provider, state, code, errorMessage string) (string, error) {
	if strings.TrimSpace(authDir) == "" {
		return "", fmt.Errorf("auth dir is empty")
	}
	canonicalProvider, err := NormalizeOAuthProvider(provider)
	if err != nil {
		return "", err
	}
	if err := ValidateOAuthState(state); err != nil {
		return "", err
	}

	state = strings.TrimSpace(state)
	if isCodexRecoveryState(state) {
		return "", s.submitCodexRecoveryCallback(state, canonicalProvider, code, errorMessage)
	}
	fileName := fmt.Sprintf(".oauth-%s-%s.oauth", canonicalProvider, state)
	filePath := filepath.Join(authDir, fileName)
	payload := oauthCallbackFilePayload{
		Code:  strings.TrimSpace(code),
		State: strings.TrimSpace(state),
		Error: strings.TrimSpace(errorMessage),
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal oauth callback payload: %w", err)
	}
	// The waiter consumes and removes the path as soon as it appears.
	// Publish a closed, private file so it can never read a partial callback.
	staged, err := os.CreateTemp(authDir, ".oauth-callback-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create oauth callback file: %w", err)
	}
	name := staged.Name()
	_, writeErr := staged.Write(data)
	if err = errors.Join(writeErr, staged.Close()); err != nil {
		_ = os.Remove(name)
		return "", fmt.Errorf("write oauth callback file: %w", err)
	}
	if err = os.Rename(name, filePath); err != nil {
		_ = os.Remove(name)
		return "", fmt.Errorf("publish oauth callback file: %w", err)
	}
	return filePath, nil
}

func (s *oauthSessionStore) submitCallback(authDir, provider, state, code, errorMessage string) (string, error) {
	canonicalProvider, err := NormalizeOAuthProvider(provider)
	if err != nil {
		return "", err
	}
	if !s.IsPending(state, canonicalProvider) {
		return "", errOAuthSessionNotPending
	}
	return s.writeCallback(authDir, canonicalProvider, state, code, errorMessage)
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
	return h.oauth.submitCallback(cfg.AuthDir, provider, state, code, message)
}
