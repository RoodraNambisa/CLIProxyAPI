package management

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

var errCredentialOwnerChanged = errors.New("credential owner changed")

// Operations share synchronization with the current handler, without
// holding its HTTP entry points, task lists, login sessions or log ring.
type credentialResources struct {
	dependencies managementContextMutex
	routing      routingBoardCache
	binding      atomic.Pointer[credentialBinding]
	planUsageURL string
	tokenWrites  sync.Mutex
}

func (h *Handler) credentialResources() *credentialResources {
	if active := h.credentialState.Load(); active != nil {
		return active
	}
	fresh := &credentialResources{}
	if h.credentialState.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return h.credentialState.Load()
}

// The immutable configuration and persistence path must come from the
// same operation, including for a multi-file upload or cascade delete.
type credentialFiles struct {
	config     *config.Config
	configPath string
}

func (h *Handler) credentialFiles() credentialFiles {
	if h == nil {
		return credentialFiles{}
	}
	return credentialFiles{config: h.currentConfig(), configPath: h.settings.path}
}

type tokenDestination struct {
	fallback coreauth.Store
	gate     *sync.Mutex
}

func (h *Handler) tokenDestination() tokenDestination {
	if h == nil {
		return tokenDestination{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tokenStore == nil {
		h.tokenStore = sdkAuth.ServiceTokenStore("")
	}
	return tokenDestination{fallback: h.tokenStore, gate: &h.credentialResources().tokenWrites}
}

func (d tokenDestination) use(owned coreauth.Store, operation func(coreauth.Store) error) error {
	if operation == nil || d.gate == nil {
		return fmt.Errorf("token store unavailable")
	}
	if owned == nil {
		owned = d.fallback
	}
	if owned == nil {
		return fmt.Errorf("token store unavailable")
	}
	d.gate.Lock()
	defer d.gate.Unlock()
	return operation(owned)
}

type credentialOperation struct {
	credentialFiles
	owner         routingOwner
	storeRevision uint64
	resources     *credentialResources
	hooks         credentialCallbacks
	tokens        tokenDestination
}

func (h *Handler) credentialOperation() credentialOperation {
	if h == nil {
		return credentialOperation{}
	}
	resources := h.credentialResources()
	for {
		owner := h.routingSnapshot()
		_, revision := owner.manager.CredentialStoreSnapshot()
		op := credentialOperation{
			credentialFiles: h.credentialFiles(), owner: owner, resources: resources, storeRevision: revision,
			hooks: h.credentialHooks(), tokens: h.tokenDestination(),
		}
		if owner.generation == resources.routing.generation.Load() {
			return op
		}
	}
}

// Reads can finish against their original scope. Check writes again after
// waiting for a mutation lease, before performing any durable operation.
func (op credentialOperation) current() bool {
	if op.resources == nil || op.resources.routing.generation.Load() != op.owner.generation {
		return false
	}
	_, revision := op.owner.manager.CredentialStoreSnapshot()
	return revision == op.storeRevision
}

func (op *credentialOperation) writeContext(ctx context.Context) context.Context {
	return op.owner.manager.WithCredentialStoreRevision(ctx, op.storeRevision)
}

func credentialOwnerChanged(err error) bool {
	return errors.Is(err, errCredentialOwnerChanged) || errors.Is(err, coreauth.ErrCredentialStoreChanged)
}
