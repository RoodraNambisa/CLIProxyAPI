package management

import (
	"context"
	"sync"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// credentialHookStore publishes the service callbacks as a single value.
// Snapshot under its own lock. Hooks can re-enter the management layer.
type credentialHookStore struct {
	mu    sync.RWMutex
	value credentialCallbacks
}

type credentialCallbacks struct {
	postAuth      coreauth.PostAuthHook
	statusChanged coreauth.AuthStatusHook
	deleted       func(context.Context, []*coreauth.Auth)
	reconcile     func(context.Context, string) ([]string, error)
	deletedCount  func() uint64
	keyLastUsed   func([]string) map[string]string
}

func (h *Handler) credentialHooks() credentialCallbacks {
	if h == nil {
		return credentialCallbacks{}
	}
	h.hooks.mu.RLock()
	defer h.hooks.mu.RUnlock()
	return h.hooks.value
}

// SetAPIKeyUsageProvider connects the read-only view of this server's client keys.
func (h *Handler) SetAPIKeyUsageProvider(read func([]string) map[string]string) {
	h.hooks.mu.Lock()
	defer h.hooks.mu.Unlock()
	h.hooks.value.keyLastUsed = read
}

// SetPostAuthHook registers a hook to be called after auth record creation but before persistence.
func (h *Handler) SetPostAuthHook(hook coreauth.PostAuthHook) {
	h.hooks.mu.Lock()
	defer h.hooks.mu.Unlock()
	h.hooks.value.postAuth = hook
}

// SetAuthStatusHook registers a hook to be called after auth status changes.
func (h *Handler) SetAuthStatusHook(hook coreauth.AuthStatusHook) {
	h.hooks.mu.Lock()
	defer h.hooks.mu.Unlock()
	h.hooks.value.statusChanged = hook
}

// SetAuthDeleteHook registers service-owned cleanup after managed credentials are deleted.
func (h *Handler) SetAuthDeleteHook(hook func(context.Context, []*coreauth.Auth)) {
	h.hooks.mu.Lock()
	defer h.hooks.mu.Unlock()
	h.hooks.value.deleted = hook
}

// SetChatGPTWebDependencyReconcileHook registers the service-level dependency cleanup hook.
func (h *Handler) SetChatGPTWebDependencyReconcileHook(hook func(context.Context, string) ([]string, error)) {
	h.hooks.mu.Lock()
	defer h.hooks.mu.Unlock()
	h.hooks.value.reconcile = hook
}

// SetChatGPTWebDeadAuthDeleteCountProvider registers the process-local deletion count provider.
func (h *Handler) SetChatGPTWebDeadAuthDeleteCountProvider(provider func() uint64) {
	h.hooks.mu.Lock()
	defer h.hooks.mu.Unlock()
	h.hooks.value.deletedCount = provider
}
