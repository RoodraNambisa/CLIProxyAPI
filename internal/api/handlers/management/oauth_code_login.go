package management

import (
	"context"
	"encoding/json"
	"errors"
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
	parent, ok := h.lifetime.begin()
	if !ok {
		stopCallbackForwarderInstance(port, forwarder)
		writeOAuthFailure(c, http.StatusServiceUnavailable, "oauth_unavailable", "login service unavailable", true)
		return false
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	h.oauth.register(state, provider, cancel)
	ctx = h.loginContext(ctx, c)
	go func() {
		defer h.lifetime.workers.Done()
		defer cancel()
		defer stopCallbackForwarderInstance(port, forwarder)
		run(ctx)
		if ctx.Err() == context.DeadlineExceeded || parent.Err() != nil {
			h.oauth.SetError(state, "OAuth login expired or cancelled")
		}
	}()
	return true
}

func (sessions *oauthSessionStore) waitCodeCallback(ctx context.Context, dir, provider, state string) (map[string]string, bool) {
	if provider == "codex" && isCodexRecoveryState(state) {
		return sessions.waitCodexRecovery(ctx, state)
	}
	path := filepath.Join(dir, fmt.Sprintf(".oauth-%s-%s.oauth", provider, state))
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil && sessions.IsPending(state, provider) {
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

type loginOwnerKey struct{}

type loginOwner struct {
	generation uint64
	revision   uint64
	directory  string
}

func (h *Handler) loginOwner() loginOwner {
	owner := h.routingSnapshot()
	_, revision := owner.manager.CredentialStoreSnapshot()
	return loginOwner{owner.generation, revision, h.configuredAuthDirSnapshot()}
}

func (h *Handler) loginContext(parent context.Context, c *gin.Context) context.Context {
	return context.WithValue(PopulateAuthContext(parent, c), loginOwnerKey{}, h.loginOwner())
}

func (h *Handler) validateLoginOwner(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if expected, ok := ctx.Value(loginOwnerKey{}).(loginOwner); ok && expected != h.loginOwner() {
		return errors.New("credential owner changed during login")
	}
	return nil
}

// Polling belongs to the management instance. A completed HTTP response
// does not cancel a login. Cancellation is direct until BeginSave wins.
func (h *Handler) startDeviceLogin(c *gin.Context, state, provider string, run func(context.Context)) bool {
	parent, ok := h.lifetime.begin()
	if !ok {
		writeOAuthFailure(c, http.StatusServiceUnavailable, "oauth_unavailable", "login service unavailable", true)
		return false
	}
	ctx, cancel := context.WithTimeout(h.loginContext(parent, c), oauthSessionTTL)
	h.oauth.register(state, provider, cancel)
	go func() {
		defer h.lifetime.workers.Done()
		defer cancel()
		if ctx.Err() == nil {
			run(ctx)
		}
		if ctx.Err() != nil {
			h.oauth.SetError(state, "OAuth login expired or cancelled")
		}
	}()
	return true
}
