package management

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// Each browser flow supplies its redirect port and optional private client.
// Both resources belong to the same attempt, including rejected setup and
// cancellation before the asynchronous provider callback starts.
type codeLogin struct {
	provider    string
	port        int
	ttl         time.Duration
	closeClient func()
}

func (h *Handler) startOAuthCodeLogin(c *gin.Context, state string, flow codeLogin, run func(context.Context)) bool {
	var forwarder *callbackLease
	cleanup := func() {
		defer forwarder.close()
		if flow.closeClient != nil {
			flow.closeClient()
		}
	}
	if isWebUIRequest(c) {
		target, err := managementCallbackURL(h.loginRequest(c).config, "/"+flow.provider+"/callback")
		if err != nil {
			cleanup()
			flow.unavailable(c, "callback server unavailable")
			return false
		}
		forwarder, err = h.oauth.forwarders.acquire(flow.port, flow.provider, target)
		if err != nil {
			cleanup()
			flow.unavailable(c, "failed to start callback server")
			return false
		}
	}
	if flow.ttl == 0 {
		flow.ttl = 5 * time.Minute
	}
	return h.launchLogin(c, state, flow.provider, flow.ttl, cleanup, run)
}

// Preserve the existing error contract for each browser entry point.
func (flow codeLogin) unavailable(c *gin.Context, message string) {
	switch flow.provider {
	case "codex":
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_callback_unavailable", message, true)
	case "google-ultra":
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Google AI Ultra callback unavailable"})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": message})
	}
}
