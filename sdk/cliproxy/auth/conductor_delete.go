package auth

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

// Delete removes an auth entry from runtime state and optionally from the backing store.
func (m *Manager) Delete(ctx context.Context, id string) error {
	defer m.NotifyRegionConsumer(id)
	_, err := m.deleteIf(ctx, id, nil)
	return err
}

// DeleteIf removes an auth only when predicate still matches the current
// runtime entry while the per-auth persistence lock is held.
func (m *Manager) DeleteIf(ctx context.Context, id string, predicate func(*Auth) bool) (bool, error) {
	defer m.NotifyRegionConsumer(id)
	return m.deleteIf(ctx, id, predicate)
}

func (m *Manager) deleteIf(ctx context.Context, id string, predicate func(*Auth) bool) (bool, error) {
	if m == nil {
		return false, nil
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, id, nil, false)
	if errDependency != nil {
		return false, errDependency
	}
	ctx = lockedDependencyCtx
	dependencyLocked := true
	defer func() {
		if dependencyLocked {
			unlockDependency()
		}
	}()

	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, id)
	if errLock != nil {
		return false, errLock
	}

	var deleted *Auth
	var deletedRuntime *Auth
	m.mu.RLock()
	if existing, ok := m.auths[id]; ok && existing != nil {
		deletedRuntime = existing
		deleted = existing.Clone()
	}
	m.mu.RUnlock()
	if deleted == nil {
		unlockPersist()
		return false, nil
	}
	if predicate != nil && !predicate(deleted.Clone()) {
		unlockPersist()
		return false, nil
	}

	shouldPersistDelete := m.store != nil && !shouldSkipPersist(ctx)
	if shouldPersistDelete && authIsRuntimeOnly(deleted) {
		shouldPersistDelete = false
	}
	var deleteErr error
	cleanupReason := "auth_removed"
	if shouldPersistDelete {
		deleteStore := m.store.Delete
		if generation := authfileguard.DeleteGenerationFromContext(ctx); generation != nil && strings.TrimSpace(generation.ExpectedHash()) != "" {
			conditionalStore, ok := m.store.(SourceConditionalDeleteStore)
			if !ok || conditionalStore == nil {
				unlockPersist()
				return false, NewDeleteOutcomeError(DeleteOutcomeRolledBack, errors.New("auth store does not support source-conditional deletion"))
			}
			deleteStore = func(deleteCtx context.Context, deleteID string) error {
				return conditionalStore.DeleteIfSourceHashMatches(deleteCtx, deleteID, generation.ExpectedHash())
			}
		}
		deleteErr = deleteStore(ctx, id)
		if deleteErr != nil {
			outcome, explicitOutcome := DeleteOutcomeFromError(deleteErr)
			if !explicitOutcome || outcome == DeleteOutcomeRolledBack {
				if persistedAuthIndexConflict(deleteErr) {
					m.MarkChatGPTWebDependencyIndexDirty()
				}
				unlockPersist()
				return false, deleteErr
			}
			if outcome == DeleteOutcomeCommitted {
				deleteErr = nil
			} else {
				cleanupReason = "auth_delete_uncertain"
			}
		}
	}

	removed := false
	m.mu.Lock()
	if current, ok := m.auths[id]; ok && current == deletedRuntime {
		m.beginAuthInstanceCleanupLocked(id)
		m.removeAuthLocked(id)
		if !shouldPersistDelete && authRelevantToChatGPTWebDependencyIndex(deleted) {
			m.dependencyIndexComplete = false
		}
		if !shouldPersistDelete && strings.EqualFold(strings.TrimSpace(deleted.Provider), "chatgpt-web") {
			m.chatGPTWebIdentityComplete = false
		}
		removed = true
	}
	if shouldPersistDelete {
		if deleteErr == nil {
			m.recordPersistedAuthDeleteLocked(id)
		} else {
			m.markChatGPTWebDependencyIndexDirtyLocked()
		}
	}
	m.mu.Unlock()
	if !removed {
		unlockPersist()
		return false, deleteErr
	}

	deleteErr = errors.Join(deleteErr, m.forgetFillOrderAfterDelete(id))
	m.syncCooldownStatus(id)
	m.cleanupRemovedAuthRuntimeStateAfterQuarantine(id)
	unlockPersist()
	unlockDependency()
	dependencyLocked = false
	m.finishAuthSessionCleanup(id, deleted, cleanupReason, nil)
	return true, deleteErr
}

// DeleteWithOperation retires an auth, runs a backing-store deletion while the
// auth persistence key is locked, and removes the runtime entry only on success.
func (m *Manager) DeleteWithOperation(ctx context.Context, id string, operation func(context.Context) error) error {
	defer m.NotifyRegionConsumer(id)
	return m.deleteWithOperation(ctx, id, operation, true)
}

// DeleteWithOperationFailClosed keeps the runtime auth removed when a backing
// deletion is rolled back. It is intended for credentials that must not become
// executable again even when their historical backing file remains.
func (m *Manager) DeleteWithOperationFailClosed(ctx context.Context, id string, operation func(context.Context) error) error {
	defer m.NotifyRegionConsumer(id)
	return m.deleteWithOperation(ctx, id, operation, false)
}

func (m *Manager) deleteWithOperation(ctx context.Context, id string, operation func(context.Context) error, restoreOnRollback bool) error {
	if operation == nil {
		return errors.New("auth manager: delete operation is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	id = strings.TrimSpace(id)
	if m == nil || id == "" {
		return operation(ctx)
	}
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, id, nil, false)
	if errDependency != nil {
		return errDependency
	}
	ctx = lockedDependencyCtx
	dependencyLocked := true
	defer func() {
		if dependencyLocked {
			unlockDependency()
		}
	}()

	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, id)
	if errLock != nil {
		return errLock
	}
	var current *Auth
	var deleted *Auth
	m.mu.Lock()
	if existing := m.auths[id]; existing != nil {
		current = existing
		deleted = existing.Clone()
		m.beginAuthInstanceCleanupLocked(id)
	}
	m.mu.Unlock()

	errOperation := operation(ctx)
	if errOperation != nil {
		outcome, explicitOutcome := DeleteOutcomeFromError(errOperation)
		if !explicitOutcome {
			outcome = DeleteOutcomeUncertain
		}
		if outcome == DeleteOutcomeRolledBack && restoreOnRollback && deleted != nil {
			m.mu.Lock()
			if m.auths[id] == current {
				restored := current.Clone()
				restored.installationID = uuid.NewString()
				restored.requestRefreshFamilyID = uuid.NewString()
				restored.instanceID = uuid.NewString()
				restored.instanceState = &authInstanceState{}
				restored.bindExecutorOwner(m.executors[executorKeyFromAuth(restored)])
				m.installAuthLocked(id, restored)
			}
			m.mu.Unlock()
		}
		removed := false
		m.mu.Lock()
		if (outcome != DeleteOutcomeRolledBack || !restoreOnRollback) && deleted != nil {
			if m.auths[id] == current {
				m.removeAuthLocked(id)
				removed = true
			}
		}
		switch outcome {
		case DeleteOutcomeCommitted:
			m.recordPersistedAuthDeleteLocked(id)
		case DeleteOutcomeUncertain:
			m.markChatGPTWebDependencyIndexDirtyLocked()
		case DeleteOutcomeRolledBack:
			if persistedAuthIndexConflict(errOperation) {
				m.markChatGPTWebDependencyIndexDirtyLocked()
			} else if !restoreOnRollback && deleted != nil {
				if authRelevantToChatGPTWebDependencyIndex(deleted) {
					m.dependencyIndexComplete = false
				}
				if strings.EqualFold(strings.TrimSpace(deleted.Provider), "chatgpt-web") {
					m.chatGPTWebIdentityComplete = false
				}
			}
		}
		m.mu.Unlock()
		if removed {
			orderErr := m.forgetFillOrderAfterDelete(id)
			if orderErr != nil {
				errOperation = errors.Join(errOperation, orderErr)
				outcome = DeleteOutcomeUncertain
			}
			m.syncCooldownStatus(id)
			m.cleanupRemovedAuthRuntimeStateAfterQuarantine(id)
		}
		unlockPersist()
		unlockDependency()
		dependencyLocked = false
		if deleted != nil {
			reason := "auth_delete_uncertain"
			if outcome == DeleteOutcomeRolledBack {
				reason = "auth_delete_rolled_back"
			} else if outcome == DeleteOutcomeCommitted {
				reason = "auth_removed"
			}
			m.finishAuthSessionCleanup(id, deleted, reason, nil)
		}
		if outcome == DeleteOutcomeCommitted {
			return nil
		}
		return errOperation
	}

	removed := false
	m.mu.Lock()
	if deleted != nil {
		if m.auths[id] == current {
			m.removeAuthLocked(id)
			removed = true
		}
	}
	m.recordPersistedAuthDeleteLocked(id)
	m.mu.Unlock()
	var orderErr error
	if removed {
		orderErr = m.forgetFillOrderAfterDelete(id)
		m.syncCooldownStatus(id)
		m.cleanupRemovedAuthRuntimeStateAfterQuarantine(id)
	}
	unlockPersist()
	unlockDependency()
	dependencyLocked = false
	if deleted != nil {
		m.finishAuthSessionCleanup(id, deleted, "auth_removed", nil)
	}
	return orderErr
}
