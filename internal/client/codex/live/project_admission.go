package live

import (
	"context"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Both project transports require a CPA caller. Temporary OAuth grants and
// the separate Codex voice switch never grant access to a project key.
func (h *Handler) beginProjectSession(c *gin.Context) (*handlerRuntime, *liveAdmission, callOwner) {
	if h == nil {
		c.AbortWithStatus(http.StatusNotFound)
		return nil, nil, callOwner{}
	}
	h.updateMu.Lock()
	runtime := h.runtime.Load()
	admission, err := h.sessionGate.begin(c.Request.Context())
	h.updateMu.Unlock()
	if err != nil {
		if errors.Is(err, errLiveDisabled) {
			c.AbortWithStatus(http.StatusNotFound)
		} else {
			liveSessionError(c, c.Request.Context(), 499, "live_cancelled", "Live session request was cancelled")
		}
		return nil, nil, callOwner{}
	}
	owner, authenticated := requestCallOwner(c)
	if _, temporary := c.Get(clientSecretContextKey); temporary || !authenticated {
		admission.close()
		writeRealtimeError(c, http.StatusUnauthorized, "Live sessions require an authenticated API caller", "authentication_error", "live_auth_required")
		return nil, nil, callOwner{}
	}
	return runtime, admission, owner
}

// Selection can run before a WebRTC response or after a WebSocket upgrade.
// Keep the public error independent of the transport and of provider secrets.
type projectFailure struct {
	status               int
	code, message, retry string
}

func (h *Handler) acquireLiveSession(c *gin.Context, ctx context.Context, delegation string, body []byte) (*auth.CodexLiveLease, *projectFailure) {
	var providers []string
	denied := false
	for _, provider := range h.manager.ModelDirectory().GetRoutingModelProviders(auth.OpenAILiveModel) {
		if !handlers.ExecutionProviderAllowedForGin(c, provider) {
			denied = true
			continue
		}
		providers = append(providers, provider)
	}
	if len(providers) == 0 && denied {
		return nil, &projectFailure{status: http.StatusForbidden, code: "provider_not_allowed", message: "API key is not allowed to use this provider"}
	}
	lifetime := h.root
	if metadata, ok := usage.RequestMetadataFromContext(ctx); ok {
		lifetime = usage.WithRequestMetadata(lifetime, metadata)
	}
	lease, err := h.manager.AcquireOpenAILiveSession(ctx, lifetime, providers, delegation, body)
	if err == nil {
		return lease, nil
	}
	var cooldown interface {
		LiveCooldownStatusCode() int
		Headers() http.Header
	}
	if errors.As(err, &cooldown) {
		return nil, &projectFailure{status: cooldown.LiveCooldownStatusCode(), code: "model_cooldown", message: "All eligible Live credentials are cooling down", retry: cooldown.Headers().Get("Retry-After")}
	}
	status := realtimeErrorStatus(err, http.StatusServiceUnavailable)
	if status == http.StatusTooManyRequests {
		return nil, &projectFailure{status: status, code: "live_rate_limited", message: "Live session request limit reached"}
	}
	return nil, &projectFailure{status: status, code: "live_auth_unavailable", message: "No eligible project API key. Configure gpt-live-1.2 on an OpenAI-compatible or Codex API channel."}
}
