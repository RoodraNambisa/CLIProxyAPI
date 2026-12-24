package auth

import (
	"context"
	"fmt"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Manager aggregates authenticators and coordinates persistence via a token store.
type Manager struct {
	mu             sync.Mutex
	lifetime       context.Context
	retire         context.CancelFunc
	legacyWriter   chan struct{}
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

// SetStore retires pending interactive work even when the same store is
// reinstalled. A save already submitted remains bound to the original store.
func (m *Manager) SetStore(store coreauth.Store) {
	m.mu.Lock()
	if m.retire != nil {
		m.retire()
	}
	m.lifetime, m.retire = nil, nil
	m.store = store
	m.mu.Unlock()
}

type loginTarget struct {
	store        coreauth.Store
	lifetime     context.Context
	legacyWriter chan struct{}
}

func (m *Manager) target(provider string) (Authenticator, loginTarget) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lifetime == nil {
		m.lifetime, m.retire = context.WithCancel(context.Background())
	}
	if m.legacyWriter == nil {
		m.legacyWriter = make(chan struct{}, 1)
	}
	return m.authenticators[provider], loginTarget{m.store, m.lifetime, m.legacyWriter}
}

// Login authenticates against one store installation. Provider I/O and
// third-party storage callbacks run outside the manager's registration lock.
func (m *Manager) Login(ctx context.Context, provider string, cfg *config.Config, opts *LoginOptions) (*coreauth.Auth, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	providerAuth, target := m.target(provider)
	if providerAuth == nil {
		return nil, "", fmt.Errorf("cliproxy auth: authenticator %s not registered", provider)
	}
	root := ""
	if cfg != nil {
		root = cfg.AuthDir
	}
	loginCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(target.lifetime, cancel)
	defer stop()
	if target.lifetime.Err() != nil {
		return nil, "", coreauth.ErrCredentialStoreChanged
	}
	record, err := providerAuth.Login(loginCtx, cfg, opts)
	if target.lifetime.Err() != nil {
		return record, "", coreauth.ErrCredentialStoreChanged
	}
	if err != nil {
		return nil, "", err
	}
	if record == nil {
		return nil, "", fmt.Errorf("cliproxy auth: authenticator %s returned nil record", provider)
	}
	if err := ctx.Err(); err != nil {
		return record, "", err
	}
	if target.store == nil {
		return record, "", nil
	}
	path, err := target.save(loginCtx, ctx, root, cfg != nil, record)
	return record, path, err
}

// A file store can be scoped without changing its base. Older stores may
// expose only a mutable directory setter. Serialize that setter and Save
// per manager, including requests which inherit the current directory.
func (t loginTarget) save(wait, caller context.Context, root string, hasConfig bool, record *coreauth.Auth) (string, error) {
	store := t.store
	if files, ok := store.(*FileTokenStore); ok {
		if hasConfig && files.baseDirSnapshot() != root {
			scoped := NewFileTokenStore()
			scoped.SetBaseDir(root)
			store = scoped
		}
	} else {
		_, atomicBinding := store.(interface{ WithDirectoryBinding(func() error) error })
		if _, legacy := store.(interface{ SetBaseDir(string) }); legacy && !atomicBinding {
			select {
			case t.legacyWriter <- struct{}{}:
				defer func() { <-t.legacyWriter }()
			case <-wait.Done():
				if t.lifetime.Err() != nil {
					return "", coreauth.ErrCredentialStoreChanged
				}
				return "", wait.Err()
			}
		}
		if err := t.lifetime.Err(); err != nil {
			return "", coreauth.ErrCredentialStoreChanged
		}
		if err := caller.Err(); err != nil {
			return "", err
		}
		if hasConfig {
			if err := authfileguard.BindMirror(store, root); err != nil {
				return "", err
			}
		}
	}
	if t.lifetime.Err() != nil {
		return "", coreauth.ErrCredentialStoreChanged
	}
	if err := caller.Err(); err != nil {
		return "", err
	}
	return store.Save(caller, record)
}
