package management

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

type loginRequestKey struct{}
type loginOwnerKey struct{}

// Capture the operation before decoding a proxy override or contacting a
// device service. Keep the view on the originating request only.
func (h *Handler) loginRequest(c *gin.Context) credentialView {
	ctx := c.Request.Context()
	if v, ok := ctx.Value(loginRequestKey{}).(credentialView); ok {
		return v
	}
	view := h.credentialView()
	c.Request = c.Request.WithContext(context.WithValue(ctx, loginRequestKey{}, view))
	return view
}

func (h *Handler) loginCurrent(b *credentialBinding) bool {
	return b != nil && b.lifetime.Err() == nil && h.credentialResources().binding.Load() == b &&
		h.credentialResources().routing.generation.Load() == b.generation
}

func (h *Handler) validateLoginOwner(ctx context.Context) error {
	if ctx != nil {
		if owner, ok := ctx.Value(loginOwnerKey{}).(*credentialBinding); ok && !h.loginCurrent(owner) {
			return errCredentialOwnerChanged
		}
	}
	return nil
}

func (v credentialView) loginContext(parent context.Context) context.Context {
	ctx := v.manager.WithCredentialStoreRevision(parent, v.binding.storeRevision)
	return context.WithValue(ctx, loginOwnerKey{}, v.binding)
}

// Device setup still belongs to the HTTP request. Its continuation belongs
// to the service only after admission. Stop both links at the handoff.
func (h *Handler) loginSetup(c *gin.Context) (context.Context, func()) {
	v := h.loginRequest(c)
	ctx, cancel := context.WithCancel(c.Request.Context())
	parent, ok := h.lifetime.begin()
	if !ok {
		cancel()
		return ctx, func() {}
	}
	stopService := context.AfterFunc(parent, cancel)
	stopOwner := context.AfterFunc(v.binding.lifetime, cancel)
	if !h.loginCurrent(v.binding) || parent.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stopService()
		stopOwner()
		cancel()
		h.lifetime.workers.Done()
	}
}

type loginWorker struct {
	context.Context
	cancel   context.CancelFunc
	lifetime *managementLifetime
	sessions *oauthSessionStore
	state    string
}

func (h *Handler) beginLogin(c *gin.Context, state, provider string, ttl time.Duration) *loginWorker {
	view := h.loginRequest(c)
	parent, available := h.lifetime.begin()
	if !available {
		writeOAuthFailure(c, http.StatusServiceUnavailable, "oauth_unavailable", "login service unavailable", true)
		return nil
	}
	ctx, cancel := context.WithTimeout(view.loginContext(PopulateAuthContext(parent, c)), ttl)
	owner := view.binding.lifetime
	// Recovery reports a specific replacement error against its exact file.
	if provider == "codex" && isCodexRecoveryState(state) {
		owner = nil
	}
	if c.Request.Context().Err() != nil || !h.loginCurrent(view.binding) || !h.oauth.registerPending(state, provider, cancel, owner) {
		cancel()
		h.lifetime.workers.Done()
		writeOAuthFailure(c, http.StatusConflict, "oauth_target_changed", "Login target changed. Start again.", true)
		return nil
	}
	worker := &loginWorker{Context: ctx, cancel: cancel, lifetime: &h.lifetime, sessions: &h.oauth, state: state}
	// A rebind that happened before registration may have missed this session.
	if !h.loginCurrent(view.binding) || ctx.Err() != nil {
		h.oauth.Cancel(state)
		worker.finish()
		writeOAuthFailure(c, http.StatusConflict, "oauth_target_changed", "Login target changed. Start again.", true)
		return nil
	}
	return worker
}

func (w *loginWorker) finish() {
	defer w.lifetime.workers.Done()
	defer w.cancel()
	if w.Err() != nil {
		w.sessions.SetError(w.state, "OAuth login expired or cancelled")
	}
}

func (h *Handler) launchLogin(c *gin.Context, state, provider string, ttl time.Duration, cleanup func(), run func(context.Context)) bool {
	w := h.beginLogin(c, state, provider, ttl)
	if w == nil {
		if cleanup != nil {
			cleanup()
		}
		return false
	}
	go func() {
		defer w.finish()
		if cleanup != nil {
			defer cleanup()
		}
		if w.Err() == nil && w.sessions.IsPending(state, provider) {
			run(w.Context)
		}
	}()
	return true
}

func (h *Handler) startDeviceLogin(c *gin.Context, state, provider string, run func(context.Context)) bool {
	return h.launchLogin(c, state, provider, oauthSessionTTL, nil, run)
}

func (h *Handler) startOAuthCodeLogin(c *gin.Context, provider, state string, port int, forwarder *callbackForwarder, run func(context.Context)) bool {
	return h.launchLogin(c, state, provider, 5*time.Minute, func() { stopCallbackForwarderInstance(port, forwarder) }, run)
}
