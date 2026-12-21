package auth

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	"github.com/tidwall/gjson"
)

const sessionAffinityResultSnapshotKey = "__session_affinity_result_snapshot"

// Each attempt observes its binding before selection. Its own selection commit
// advances the observation; an unrelated rebind makes a later result a no-op.
type sessionBindingSnapshot struct {
	signal               *atomic.Pointer[session.BindingSignal]
	allowSpillover       bool
	preserveBinding      bool
	mu                   sync.Mutex
	cache                *SessionCache
	provider, model, key string
	version              uint64
}

func (s *SessionAffinitySelector) captureBindingSnapshot(ctx context.Context, provider, model string, opts core.Options) *sessionBindingSnapshot {
	if s == nil || s.cache == nil {
		return nil
	}
	primary, _ := s.sessionIDs(ctx, opts)
	if primary == "" {
		return nil
	}
	model = canonicalModelKey(model)
	key := provider + "::" + primary + "::" + model
	snapshot := &sessionBindingSnapshot{cache: s.cache, provider: provider, model: model, key: key}
	if turn := core.WebsocketTurnFromContext(ctx); turn != nil {
		snapshot.signal = &turn.Affinity
		snapshot.version = s.cache.observeWebsocketBinding(ctx, key, snapshot.signal)
	} else {
		snapshot.version = s.cache.bindingVersion(key)
	}
	return snapshot
}

func (m *Manager) withSessionAffinityResultSnapshot(ctx context.Context, providers []string, model string, opts core.Options, payloads ...[]byte) core.Options {
	selector := m.selectorForContext(ctx)
	var snapshot *sessionBindingSnapshot
	if observer, ok := selector.(interface {
		captureBindingSnapshot(context.Context, string, string, core.Options) *sessionBindingSnapshot
	}); ok {
		snapshot = observer.captureBindingSnapshot(ctx, affinityProviderKey(providers), selectionArgForSelector(selector, model), opts)
	}
	if snapshot != nil {
		policy := m.selectionPolicy(ctx)
		if policy != nil && policy.spilloverPossible {
			snapshot.allowSpillover = true
			for _, body := range append(payloads, opts.OriginalRequest) {
				if gjson.GetBytes(body, "previous_response_id").String() != "" || gjson.GetBytes(body, "input.#(encrypted_content)").Exists() {
					snapshot.allowSpillover = false
					break
				}
			}
		}
	}
	if snapshot == nil && opts.Metadata[sessionAffinityResultSnapshotKey] == nil {
		return opts
	}
	metadata := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		metadata[key] = value
	}
	delete(metadata, sessionAffinityResultSnapshotKey)
	if snapshot != nil {
		metadata[sessionAffinityResultSnapshotKey] = snapshot
	}
	opts.Metadata = metadata
	return opts
}

func sessionBindingSnapshotFromOptions(opts core.Options, cache *SessionCache) *sessionBindingSnapshot {
	snapshot, _ := opts.Metadata[sessionAffinityResultSnapshotKey].(*sessionBindingSnapshot)
	if snapshot == nil || snapshot.cache != cache {
		return nil
	}
	return snapshot
}

func (s *sessionBindingSnapshot) bind(authID string) sessionMutation {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.preserveBinding {
		return sessionMutation{}
	}
	mutation := s.cache.setWithRollbackIfVersion(s.key, authID, s.version, s.signal)
	if mutation.version != 0 {
		s.version = mutation.bindingVersion
	}
	return mutation
}

func (s *sessionBindingSnapshot) release(authID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.preserveBinding {
		return
	}
	if s.cache.invalidateBindingIfVersion(s.key, authID, s.version) {
		s.version = 0
	}
}

func (m *Manager) releaseNotFoundSessionBinding(ctx context.Context, result executionResult, opts core.Options) {
	if result.Success || result.availabilityNeutral || result.Error == nil || result.Model == "" || result.authInstanceID == "" || isKnownRequestFault(result.Error) {
		return
	}
	if result.Error.HTTPStatus != http.StatusNotFound && !IsModelNotFoundError(result.Error) {
		return
	}
	selector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector)
	if !ok || selector == nil || !selector.failover {
		return
	}
	snapshot := sessionBindingSnapshotFromOptions(opts, selector.cache)
	if snapshot == nil {
		return
	}
	// Keep retirement and replacement atomic with the conditional cache removal.
	m.mu.RLock()
	defer m.mu.RUnlock()
	current := m.credentials.get(result.AuthID)
	if current != nil && current.instanceID == result.authInstanceID && !m.credentials.sessionCleanupPendingLocked(result.AuthID) {
		snapshot.release(result.AuthID)
	}
}
