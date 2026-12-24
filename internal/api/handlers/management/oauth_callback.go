package management

import (
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"
)

type oauthCallbackRequest struct {
	Provider    string `json:"provider"`
	RedirectURL string `json:"redirect_url"`
	Code        string `json:"code"`
	State       string `json:"state"`
	Error       string `json:"error"`
}

func (h *Handler) PostOAuthCallback(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	cfg := h.currentConfig()
	if cfg == nil {
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_unavailable", "handler not initialized", true)
		return
	}

	var req oauthCallbackRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_request", "invalid body", false)
		return
	}

	canonicalProvider, err := NormalizeOAuthProvider(req.Provider)
	if err != nil {
		if errors.Is(err, errRetiredGeminiCLIOAuth) {
			c.JSON(http.StatusGone, gin.H{"status": "error", "error": err.Error()})
			return
		}
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_provider", "unsupported provider", false)
		return
	}

	state := strings.TrimSpace(req.State)
	code := strings.TrimSpace(req.Code)
	errMsg := strings.TrimSpace(req.Error)

	if rawRedirect := strings.TrimSpace(req.RedirectURL); rawRedirect != "" {
		u, errParse := url.Parse(rawRedirect)
		if errParse != nil {
			writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_callback", "invalid redirect_url", false)
			return
		}
		q := u.Query()
		if canonicalProvider == "codex" && (len(q["state"]) > 1 || len(q["code"]) > 1 ||
			state != "" && q.Has("state") && state != strings.TrimSpace(q.Get("state")) ||
			code != "" && q.Has("code") && code != strings.TrimSpace(q.Get("code"))) {
			writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_callback", "Conflicting callback parameters.", false)
			return
		}
		if state == "" {
			state = strings.TrimSpace(q.Get("state"))
		}
		if code == "" {
			code = strings.TrimSpace(q.Get("code"))
		}
		if errMsg == "" {
			errMsg = strings.TrimSpace(q.Get("error"))
			if errMsg == "" {
				errMsg = strings.TrimSpace(q.Get("error_description"))
			}
		}
	}

	if state == "" {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_state", "state is required", false)
		return
	}
	if err := ValidateOAuthState(state); err != nil {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_state", "invalid state", false)
		return
	}
	if code == "" && errMsg == "" {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_callback", "code or error is required", false)
		return
	}

	sessionProvider, sessionStatus, ok := h.oauth.lookup(state)
	if !ok {
		writeOAuthFailure(c, http.StatusNotFound, "oauth_session_expired", "unknown or expired state", true)
		return
	}
	if sessionStatus != "" && canonicalProvider == "codex" && h.oauth.acknowledgeRetiredLogin(state) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
		return
	}
	if sessionStatus != "" {
		writeOAuthFailure(c, http.StatusConflict, "oauth_not_pending", "oauth flow is not pending", false)
		return
	}
	if !strings.EqualFold(sessionProvider, canonicalProvider) {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_provider", "provider does not match state", false)
		return
	}
	if canonicalProvider == "xai" {
		if errCallback := h.oauth.submitXAI(state, code, errMsg, req.RedirectURL); errCallback != nil {
			c.JSON(http.StatusConflict, gin.H{"status": "error", "error": errCallback.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
		return
	}

	if _, errWrite := h.oauth.submitCallback(cfg.AuthDir, canonicalProvider, state, code, errMsg); errWrite != nil {
		if errors.Is(errWrite, errInvalidOAuthState) {
			writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_callback", "Invalid callback.", false)
			return
		}
		if errors.Is(errWrite, errOAuthSessionNotPending) {
			writeOAuthFailure(c, http.StatusConflict, "oauth_not_pending", "oauth flow is not pending", false)
			return
		}
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_callback_failed", "failed to persist oauth callback", true)
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}
