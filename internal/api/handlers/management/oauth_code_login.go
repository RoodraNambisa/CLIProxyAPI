package management

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/gin-gonic/gin"
)

// The login outlives the start request. Cancellation owns the callback wait
// and provider requests up to the atomic transition to saving.
func (h *Handler) startOAuthCodeLogin(c *gin.Context, provider, state string, port int, forwarder *callbackForwarder, run func(context.Context)) bool {
	h.mu.Lock()
	if h.cleanupCtx == nil {
		h.cleanupCtx, h.cleanupCancel = context.WithCancel(context.Background())
	}
	if h.cleanupCancel == nil {
		h.mu.Unlock()
		stopCallbackForwarderInstance(port, forwarder)
		writeOAuthFailure(c, http.StatusServiceUnavailable, "oauth_unavailable", "login service unavailable", true)
		return false
	}
	parent := h.cleanupCtx
	h.cleanupWG.Add(1)
	h.mu.Unlock()

	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	oauthSessions.register(state, provider, cancel)
	ctx = PopulateAuthContext(ctx, c)
	go func() {
		defer h.cleanupWG.Done()
		defer cancel()
		defer stopCallbackForwarderInstance(port, forwarder)
		run(ctx)
		if ctx.Err() == context.DeadlineExceeded || parent.Err() != nil {
			SetOAuthSessionError(state, "OAuth login expired or cancelled")
		}
	}()
	return true
}

func waitOAuthCodeCallback(ctx context.Context, dir, provider, state string) (map[string]string, bool) {
	if provider == "codex" && isCodexRecoveryState(state) {
		return waitCodexRecoveryCallback(ctx, state)
	}
	path := filepath.Join(dir, fmt.Sprintf(".oauth-%s-%s.oauth", provider, state))
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil && IsOAuthSessionPending(state, provider) {
		if data, err := os.ReadFile(path); err == nil {
			var payload map[string]string
			_ = json.Unmarshal(data, &payload)
			_ = os.Remove(path)
			return payload, true
		}
		select {
		case <-ctx.Done():
			return nil, false
		case <-ticker.C:
		}
	}
	return nil, false
}
