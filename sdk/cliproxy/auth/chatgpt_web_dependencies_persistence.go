package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ReconcileChatGPTWebDependencies removes retained Codex sources that no
// longer have linked Web dependents. Ambiguous source UIDs fail closed.
func (m *Manager) ReconcileChatGPTWebDependencies(ctx context.Context) ([]string, error) {
	if m == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	auths := m.List()
	deleted := make([]string, 0)
	var reconcileErr error
	for _, source := range auths {
		if !ChatGPTWebAuthRetainedForDependents(source) {
			continue
		}
		uid := ChatGPTWebCredentialUID(source)
		if uid == "" {
			reconcileErr = errors.Join(reconcileErr, fmt.Errorf("retained codex auth %s has no credential UID", source.ID))
			continue
		}
		removed, errDelete := m.deleteRetainedCodexSourceIfOrphan(ctx, source.ID, uid)
		if errDelete != nil {
			reconcileErr = errors.Join(reconcileErr, fmt.Errorf("delete retained codex auth %s: %w", source.ID, errDelete))
			continue
		}
		if removed {
			deleted = append(deleted, source.ID)
		}
	}
	return deleted, reconcileErr
}

// PersistedAuthSnapshot returns the authoritative store view.
func (m *Manager) PersistedAuthSnapshot(ctx context.Context) ([]*Auth, error) {
	if m == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if auths, complete := m.readCredentials().persistedAuthIndexSnapshot(); complete {
		return auths, nil
	}
	// A store enumeration can be comparatively expensive for large file-backed
	// credential sets. Hold the persistence writer turnstile while it runs so new
	// auth mutations wait and existing readers drain. This prevents durable saves
	// and deletes from changing the store revision after the scan starts; otherwise
	// a busy refresh loop can invalidate every completed walk and force a restart.
	//
	// A caller already inside an auth mutation owns a persistence read lock and
	// cannot upgrade it to the write barrier. Such callers still share the
	// serialized refresh below; the first ordinary caller establishes the writer
	// turnstile so existing readers drain without admitting new persistence work.
	unlockBarrier := func() {}
	if authMutationTokenForManager(ctx, m) == nil {
		var errBarrier error
		unlockBarrier, errBarrier = m.writes.exclusive(ctx)
		if errBarrier != nil {
			return nil, errBarrier
		}
		defer unlockBarrier()
		if auths, complete := m.readCredentials().persistedAuthIndexSnapshot(); complete {
			return auths, nil
		}
	}
	if errLock := m.persistedSnapshotRefresh.lock(ctx); errLock != nil {
		return nil, errLock
	}
	defer m.persistedSnapshotRefresh.unlock()
	for {
		if auths, complete := m.readCredentials().persistedAuthIndexSnapshot(); complete {
			return auths, nil
		}
		m.mu.RLock()
		store := m.storage.backend
		persistedRevision := m.credentials.persistedRevision
		storeRevision := m.storage.revision
		m.mu.RUnlock()
		if store == nil {
			return nil, nil
		}
		persistedAuths, errList := store.List(ctx)
		if errList != nil {
			m.MarkChatGPTWebDependencyIndexDirty()
			return nil, errList
		}
		auths := make([]*Auth, 0, len(persistedAuths))
		for _, auth := range persistedAuths {
			if auth != nil && strings.TrimSpace(auth.ID) != "" {
				auths = append(auths, auth.Clone())
			}
		}
		m.mu.Lock()
		stable := m.credentials.persistedRevision == persistedRevision && m.storage.revision == storeRevision
		if stable {
			m.rebuildAuthIndexesLocked(auths, true)
		} else {
			m.credentials.invalidateSnapshotLocked()
		}
		m.mu.Unlock()
		if stable {
			return auths, nil
		}
		if errContext := ctx.Err(); errContext != nil {
			return nil, errContext
		}
	}
}

// CompleteAuthSnapshot returns current runtime credentials plus persisted-only
// records. Runtime records win when an ID exists in both views.
func (m *Manager) CompleteAuthSnapshot(ctx context.Context) ([]*Auth, error) {
	if m == nil {
		return nil, nil
	}
	runtimeAuths := m.List()
	persistedAuths, errList := m.PersistedAuthSnapshot(ctx)
	if errList != nil {
		return nil, errList
	}
	byID := make(map[string]*Auth, len(persistedAuths)+len(runtimeAuths))
	for _, auth := range persistedAuths {
		if auth != nil && strings.TrimSpace(auth.ID) != "" {
			byID[auth.ID] = auth.Clone()
		}
	}
	for _, auth := range runtimeAuths {
		if auth == nil || strings.TrimSpace(auth.ID) == "" {
			continue
		}
		byID[auth.ID] = auth.Clone()
	}
	auths := make([]*Auth, 0, len(byID))
	for _, auth := range byID {
		auths = append(auths, auth)
	}
	return auths, nil
}

// UpdateIfCurrentSourceHash persists and installs updated only when expected is
// still current and its persisted source generation has not changed.
func (m *Manager) UpdateIfCurrentSourceHash(ctx context.Context, expected, updated *Auth) (*Auth, bool, error) {
	if m == nil || expected == nil || updated == nil {
		return nil, false, nil
	}
	if !m.SupportsSourceConditionalSave() {
		return nil, false, errors.New("auth store does not support source-conditional save")
	}
	expectedHash := authSourceHash(expected)
	if expectedHash == "" {
		return nil, false, fmt.Errorf("auth %s has no source generation", expected.ID)
	}
	ctx = WithSourceHashSavePrecondition(ctx, expectedHash)
	return m.UpdateIfCurrent(ctx, expected, updated)
}

// UpdatePersistedIfCurrentSourceHash conditionally updates a credential that is
// present in the store but not installed in this manager's runtime view.
func (m *Manager) UpdatePersistedIfCurrentSourceHash(ctx context.Context, expected, updated *Auth) (*Auth, bool, error) {
	if m == nil || expected == nil || updated == nil || strings.TrimSpace(expected.ID) == "" || expected.ID != updated.ID {
		return nil, false, nil
	}
	if !m.SupportsSourceConditionalSave() {
		return nil, false, errors.New("auth store does not support source-conditional save")
	}
	expectedHash := authSourceHash(expected)
	if expectedHash == "" {
		return nil, false, fmt.Errorf("auth %s has no source generation", expected.ID)
	}
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, expected.ID)
	if errLock != nil {
		return nil, false, errLock
	}
	defer unlockPersist()
	m.mu.RLock()
	runtimeCurrent := m.credentials.get(expected.ID)
	m.mu.RUnlock()
	if runtimeCurrent != nil {
		return nil, false, nil
	}
	updated = updated.Clone()
	if errPersist := m.persistWithoutLock(WithSourceHashSavePrecondition(ctx, expectedHash), updated, false); errPersist != nil {
		return nil, false, errPersist
	}
	return updated.Clone(), true, nil
}

// SupportsSourceConditionalSave reports whether the configured auth store can
// reject an update when its persisted source generation changed externally.
func (m *Manager) SupportsSourceConditionalSave() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	_, supported := m.storage.backend.(SourceConditionalSaveStore)
	m.mu.RUnlock()
	return supported
}

// SupportsSourceConditionalDelete reports whether the configured auth store
// can reject deletion when the persisted credential generation changed.
func (m *Manager) SupportsSourceConditionalDelete() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	_, supported := m.storage.backend.(SourceConditionalDeleteStore)
	m.mu.RUnlock()
	return supported
}

// DeleteIfCurrentSourceHash removes exactly the persisted credential version
// represented by expected. It is used to compensate a conversion whose source
// reservation could not be finalized without deleting a concurrent replacement.
func (m *Manager) DeleteIfCurrentSourceHash(ctx context.Context, expected *Auth) (bool, error) {
	if m == nil || expected == nil || strings.TrimSpace(expected.ID) == "" {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	expectedHash := authSourceHash(expected)
	if expectedHash == "" {
		return false, fmt.Errorf("auth %s has no source generation", expected.ID)
	}
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, expected.ID, expected, false)
	if errDependency != nil {
		return false, errDependency
	}
	ctx = lockedDependencyCtx
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, expected.ID)
	if errLock != nil {
		unlockDependency()
		return false, errLock
	}
	store, ok := m.storage.backend.(SourceConditionalDeleteStore)
	if !ok || store == nil {
		unlockPersist()
		unlockDependency()
		return false, errors.New("auth store does not support source-conditional deletion")
	}
	m.mu.RLock()
	currentRuntime := m.credentials.get(expected.ID)
	var removed *Auth
	if currentRuntime != nil {
		removed = currentRuntime.Clone()
	}
	m.mu.RUnlock()
	if currentRuntime != nil && authSourceHash(currentRuntime) != expectedHash {
		unlockPersist()
		unlockDependency()
		return false, nil
	}
	errDelete := store.DeleteIfSourceHashMatches(ctx, expected.ID, expectedHash)
	if errDelete != nil {
		if outcome, explicit := DeleteOutcomeFromError(errDelete); !explicit || outcome != DeleteOutcomeCommitted {
			m.MarkChatGPTWebDependencyIndexDirty()
			unlockPersist()
			unlockDependency()
			return false, errDelete
		}
	}
	removedRuntime := false
	m.mu.Lock()
	if currentRuntime != nil {
		if m.credentials.get(expected.ID) == currentRuntime {
			m.beginAuthInstanceCleanupLocked(expected.ID)
			m.removeAuthLocked(expected.ID)
			removedRuntime = true
		}
	}
	m.credentials.recordPersistedAuthDeleteLocked(expected.ID)
	m.mu.Unlock()
	orderErr := m.forgetFillOrderAfterDelete(expected.ID)
	if removedRuntime {
		m.syncCooldownStatus(expected.ID)
		m.cleanupRemovedAuthRuntimeStateAfterQuarantine(expected.ID)
	}
	unlockPersist()
	unlockDependency()
	if removedRuntime {
		defer m.NotifyRegionConsumer(expected.ID)
		m.finishAuthSessionCleanup(expected.ID, removed, "auth_removed", nil)
	}
	return true, orderErr
}
