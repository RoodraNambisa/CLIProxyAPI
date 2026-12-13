package management

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func watchOAuthSessionCancel(pollCtx context.Context, cancel context.CancelFunc, state, provider string) {
	if cancel == nil {
		return
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-pollCtx.Done():
			return
		case <-ticker.C:
			if !IsOAuthSessionPending(state, provider) {
				cancel()
				return
			}
		}
	}
}

// CancelAuthSession cancels a pending OAuth session identified by state.
func (h *Handler) CancelAuthSession(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	state := strings.TrimSpace(c.Query("state"))
	if state == "" {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_state", "missing state", false)
		return
	}
	if err := ValidateOAuthState(state); err != nil {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_state", "invalid state", false)
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok", "cancelled": CancelOAuthSession(state)})
}

func (h *Handler) GetAuthStatus(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	state := strings.TrimSpace(c.Query("state"))
	if state == "" {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
		return
	}
	if err := ValidateOAuthState(state); err != nil {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_oauth_state", "invalid state", false)
		return
	}

	session, ok := oauthSessions.Get(state)
	if isCodexRecoveryState(state) || ok && (session.recovery != nil || session.Provider == "codex") {
		switch {
		case !ok:
			c.JSON(http.StatusOK, errCodexRecoveryExpired.response())
		case session.recovery != nil:
			c.JSON(http.StatusOK, session.recovery.response())
		case session.Status == oauthSessionCancelledStatus:
			writeOAuthFailure(c, http.StatusOK, "oauth_cancelled", oauthSessionCancelledStatus, true)
		case session.Status != "":
			writeOAuthFailure(c, http.StatusOK, "oauth_failed", session.Status, true)
		default:
			c.JSON(http.StatusOK, gin.H{"status": "wait"})
		}
		return
	}
	status := session.Status
	if !ok {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
		return
	}
	if status != "" {
		c.JSON(http.StatusOK, gin.H{"status": "error", "error": status})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "wait"})
}

// PopulateAuthContext extracts request info and adds it to the context
func PopulateAuthContext(ctx context.Context, c *gin.Context) context.Context {
	if proxy, ok := c.Request.Context().Value(loginProxyKey{}).(loginProxy); ok {
		ctx = context.WithValue(ctx, loginProxyKey{}, proxy)
	}
	info := &coreauth.RequestInfo{
		Query:   c.Request.URL.Query(),
		Headers: c.Request.Header.Clone(),
	}
	return coreauth.WithRequestInfo(ctx, info)
}
