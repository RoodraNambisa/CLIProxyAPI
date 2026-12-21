package management

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// credentialView is a request-scoped read model. All rows, including those
// read from disk, are projected through the same configuration and runtimes.
type credentialView struct {
	credentialFiles
	manager *coreauth.Manager
	proxies *proxypool.Manager
	cache   *credentialViewCache
}

// A cache never retains the source manager. Rebinding drops the cache, so
// results already in flight can only populate the old view.
type credentialViewCache struct {
	generation    uint64
	storeRevision uint64
	root          string
	checks        authFileProxyChecks
	pages         authFilesPaginationCache
}

func (h *Handler) credentialView() credentialView {
	if h == nil {
		return credentialView{cache: &credentialViewCache{}}
	}
	state := h.credentialResources()
	// Publish a lazily supplied configuration before taking the handler lock.
	_ = h.currentConfig()
	for {
		h.mu.Lock()
		generation := state.routing.generation.Load()
		cached := state.views.Load()
		view := credentialView{
			credentialFiles: credentialFiles{config: h.settings.published.Load(), configPath: h.settings.path},
			manager:         h.authManager, proxies: h.proxyPoolManager,
		}
		h.mu.Unlock()
		_, version := view.manager.CredentialStoreSnapshot()
		root := ""
		if view.config != nil {
			root = view.config.AuthDir
		}
		if cached == nil || cached.generation != generation || cached.root != root || cached.storeRevision != version {
			next := &credentialViewCache{generation: generation, storeRevision: version, root: root}
			// On the first load both views can be nil while a proxy pool is
			// replaced. Publish only the pool and manager captured together.
			h.mu.Lock()
			installed := h.proxyPoolManager == view.proxies && h.authManager == view.manager && state.routing.generation.Load() == generation && state.views.CompareAndSwap(cached, next)
			h.mu.Unlock()
			if !installed {
				continue
			}
			cached = next
		}
		if state.routing.generation.Load() == generation && state.views.Load() == cached {
			view.cache = cached
			return view
		}
	}
}

func (resources *credentialResources) resetDirectory() {
	resources.routing.reset()
	resources.views.Store(nil)
}
