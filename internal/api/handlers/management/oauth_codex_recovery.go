package management

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// A recognizable random state lets polling distinguish an expired recovery
// from the legacy success convention of deleting ordinary OAuth sessions.
const codexRecoveryStatePrefix = "codex-recovery-"

func isCodexRecoveryState(state string) bool {
	return strings.HasPrefix(state, codexRecoveryStatePrefix)
}

type codexRecoveryFailure struct {
	status        int
	code, message string
	retryable     bool
}

func (e *codexRecoveryFailure) response() gin.H {
	body := managementRequestError(e.code, e.message, e.message, e.retryable)
	body["status"] = "error"
	return body
}

func writeOAuthFailure(c *gin.Context, status int, code, message string, retryable bool) {
	e := codexRecoveryFailure{status, code, message, retryable}
	c.JSON(status, e.response())
}

var (
	errCodexLoginExists         = &codexRecoveryFailure{http.StatusConflict, "credential_already_exists", "This Codex credential already exists. Reauthorize the existing credential from the credential list.", false}
	errCodexRecoveryUnsupported = &codexRecoveryFailure{http.StatusBadRequest, "codex_reauthorize_unsupported", "Only a managed local Codex OAuth file can be reauthorized.", false}
	errCodexRecoveryChanged     = &codexRecoveryFailure{http.StatusConflict, "credential_changed", "The credential changed. Reload the list and start again.", true}
	errCodexRecoveryIdentity    = &codexRecoveryFailure{http.StatusConflict, "credential_identity_unverifiable", "The workspace and user cannot be verified for this credential.", false}
	errCodexRecoveryMismatch    = &codexRecoveryFailure{http.StatusConflict, "credential_identity_mismatch", "A fresh grant for the same workspace and user is required.", false}
	errCodexRecoverySave        = &codexRecoveryFailure{http.StatusInternalServerError, "credential_save_failed", "The credential could not be saved.", true}
	errCodexRecoveryUncertain   = &codexRecoveryFailure{http.StatusInternalServerError, "credential_save_uncertain", "The save outcome is uncertain. Check the current credential before trying again.", false}
	errCodexRecoveryExpired     = &codexRecoveryFailure{http.StatusGone, "oauth_session_expired", "The authorization session expired. Start again.", true}
)

// No credential, callback code, proxy or upstream response is retained for polling.
type codexRecoveryResult struct {
	saved, adopted, inferenceVerified, renewalVerified bool
	renewalVerifiedAt                                  time.Time
	verification, stage, renewal                       string
	failure                                            *codexRecoveryFailure
}

func (r codexRecoveryResult) response() gin.H {
	body := gin.H{"status": "ok"}
	if r.failure != nil {
		body = r.failure.response()
	} else if r.verification == "verifying" {
		body["status"] = "wait"
	}
	body["saved"], body["adopted"] = r.saved, r.adopted
	body["inference_verified"], body["renewal_verified"] = r.inferenceVerified, r.renewalVerified
	if r.renewalVerified && !r.renewalVerifiedAt.IsZero() {
		body["renewal_verified_at"] = r.renewalVerifiedAt
	}
	if r.verification != "" {
		body["verification_status"] = r.verification
	}
	if r.stage != "" {
		body["recovery_stage"] = r.stage
	}
	if r.renewal != "" {
		body["renewal_state"] = r.renewal
	}
	return body
}

func (s *oauthSessionStore) publishCodexRecovery(state string, result codexRecoveryResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session, ok := s.sessions[state]
	if !ok || session.Provider != "codex" || session.Status != "" || session.Phase == oauthSessionPhaseComplete {
		return
	}
	session.recovery = &result
	if result.verification != "verifying" {
		session.stopLogin()
		if result.failure != nil {
			session.Status = result.failure.message
		}
		session.Phase = oauthSessionPhaseComplete
	}
	session.ExpiresAt = time.Now().Add(s.ttl)
	s.sessions[state] = session
}

// Both browser redirects and pasted callbacks use this same one-shot handoff.
// Keep cancellation possible through the exchange, until BeginSave wins.
func (s *oauthSessionStore) submitCodexRecoveryCallback(state, provider, code, message string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeExpiredLocked(time.Now())
	session, ok := s.sessions[state]
	if !ok || provider != "codex" || session.Provider != provider || session.Status != "" ||
		session.Phase != oauthSessionPhasePending || session.callback == nil || session.callbackSubmitted {
		return errOAuthSessionNotPending
	}
	code = strings.TrimSpace(code)
	if message != "" {
		code, message = "", "authorization_denied"
	} else if code == "" || len(code) > 8192 || strings.ContainsAny(code, "\r\n\x00") {
		return errInvalidOAuthState
	}
	session.callbackSubmitted = true
	s.sessions[state] = session
	session.callback <- oauthCallbackFilePayload{State: state, Code: code, Error: message}
	return nil
}

func (sessions *oauthSessionStore) waitCodexRecovery(ctx context.Context, state string) (map[string]string, bool) {
	session, ok := sessions.Get(state)
	if !ok || session.callback == nil {
		return nil, false
	}
	select {
	case <-ctx.Done():
		return nil, false
	case callback := <-session.callback:
		return map[string]string{"state": callback.State, "code": callback.Code, "error": callback.Error}, ctx.Err() == nil
	}
}
