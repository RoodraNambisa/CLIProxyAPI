package management

import (
	"context"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// credentialView is a request-scoped read model. All rows, including those
// read from disk, are projected through the same configuration and runtimes.
type credentialView struct {
	credentialFiles
	manager *coreauth.Manager
	proxies *proxypool.Manager
	binding *credentialBinding
}

// A binding owns the derived state for a single directory and storage
// revision. It does not retain its manager. Retiring it cancels work and
// detaches previous task results and caches from the next binding.
type credentialBinding struct {
	// Separate two bindings even when their in-memory revisions start at
	// the same value. This identifier carries no account or path data.
	scopeID       string
	lifetime      context.Context
	retire        context.CancelFunc
	plans         planRefreshController
	generation    uint64
	storeRevision uint64
	root          string
	checks        authFileProxyChecks
	pages         authFilesPaginationCache
}

func (h *Handler) credentialView() credentialView {
	if h == nil {
		return credentialView{binding: &credentialBinding{}}
	}
	state := h.credentialResources()
	// Publish a lazily supplied configuration before taking the handler lock.
	_ = h.currentConfig()
	for {
		h.mu.Lock()
		generation := state.routing.generation.Load()
		bound := state.binding.Load()
		view := credentialView{
			credentialFiles: credentialFiles{config: h.settings.published.Load(), configPath: h.settings.path},
			manager:         h.authManager, proxies: h.proxyPoolManager,
		}
		h.mu.Unlock()
		lifetime, version := view.manager.CredentialStoreLifetime()
		root := ""
		if view.config != nil {
			root = view.config.AuthDir
		}
		if bound == nil || bound.generation != generation || bound.root != root || bound.storeRevision != version {
			ctx, cancel := context.WithCancel(lifetime)
			next := &credentialBinding{scopeID: uuid.NewString(), generation: generation, storeRevision: version, root: root, lifetime: ctx, retire: cancel}
			// On the first load both views can be nil while a proxy pool is
			// replaced. Publish only the pool and manager captured together.
			h.mu.Lock()
			installed := h.proxyPoolManager == view.proxies && h.authManager == view.manager && state.routing.generation.Load() == generation && state.binding.CompareAndSwap(bound, next)
			h.mu.Unlock()
			if !installed {
				cancel()
				continue
			}
			if bound != nil {
				bound.retire()
			}
			bound = next
		}
		if bound.lifetime.Err() == nil && state.routing.generation.Load() == generation && state.binding.Load() == bound {
			view.binding = bound
			return view
		}
	}
}

func (resources *credentialResources) resetDirectory() {
	resources.routing.reset()
	resources.retireBinding()
}

func (r *credentialResources) retireBinding() {
	if old := r.binding.Swap(nil); old != nil {
		old.retire()
	}
}
