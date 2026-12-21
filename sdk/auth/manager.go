package auth

import (
	"context"
	"fmt"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Manager aggregates authenticators and coordinates persistence via a token store.
type Manager struct {
	mu             sync.RWMutex
	revision       uint64
	authenticators map[string]Authenticator
	store          coreauth.Store
}

// NewManager constructs a manager with the provided token store and authenticators.
// If store is nil, the caller must set it later using SetStore.
func NewManager(store coreauth.Store, authenticators ...Authenticator) *Manager {
	mgr := &Manager{
		authenticators: make(map[string]Authenticator),
		store:          store,
	}
	for i := range authenticators {
		mgr.Register(authenticators[i])
	}
	return mgr
}

// Register adds or replaces an authenticator keyed by its provider identifier.
func (m *Manager) Register(a Authenticator) {
	if a == nil {
		return
	}
	provider := a.Provider()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.authenticators == nil {
		m.authenticators = make(map[string]Authenticator)
	}
	m.authenticators[provider] = a
}

// SetStore updates the token store used for persistence.
func (m *Manager) SetStore(store coreauth.Store) {
	m.mu.Lock()
	m.store = store
	m.revision++
	m.mu.Unlock()
}

// Login executes the provider login flow and persists the resulting auth record.
func (m *Manager) Login(ctx context.Context, provider string, cfg *config.Config, opts *LoginOptions) (*coreauth.Auth, string, error) {
	m.mu.RLock()
	auth, ok := m.authenticators[provider]
	store, revision := m.store, m.revision
	m.mu.RUnlock()
	root := ""
	if cfg != nil {
		root = cfg.AuthDir
	}
	if !ok {
		return nil, "", fmt.Errorf("cliproxy auth: authenticator %s not registered", provider)
	}

	record, err := auth.Login(ctx, cfg, opts)
	if err != nil {
		return nil, "", err
	}
	if record == nil {
		return nil, "", fmt.Errorf("cliproxy auth: authenticator %s returned nil record", provider)
	}

	if store == nil {
		return record, "", nil
	}
	m.mu.RLock()
	stale := m.revision != revision
	m.mu.RUnlock()
	if stale {
		return record, "", fmt.Errorf("cliproxy auth: credential store changed during login")
	}
	if cfg != nil {
		// A login may choose a different root from the caller's long-lived
		// store. Never retarget a file store used by another concurrent login.
		if files, ok := store.(*FileTokenStore); ok {
			if files.baseDirSnapshot() != root {
				scoped := NewFileTokenStore()
				scoped.SetBaseDir(root)
				store = scoped
			}
		} else if setter, ok := store.(interface{ SetBaseDir(string) }); ok {
			setter.SetBaseDir(root)
		}
	}
	savedPath, err := store.Save(ctx, record)
	if err != nil {
		return record, "", err
	}
	return record, savedPath, nil
}
