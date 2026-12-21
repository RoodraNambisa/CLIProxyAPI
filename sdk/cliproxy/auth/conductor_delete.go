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
	_, err := m.deleteIf(ctx, id, nil)
	return err
}

// DeleteIf removes an auth only when predicate still matches the current
// runtime entry while the per-auth persistence lock is held.
func (m *Manager) DeleteIf(ctx context.Context, id string, predicate func(*Auth) bool) (bool, error) {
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
	if existing, ok := m.credentials.lookup(id); ok && existing != nil {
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

	shouldPersistDelete := m.storage.backend != nil && !shouldSkipPersist(ctx)
	if shouldPersistDelete && authIsRuntimeOnly(deleted) {
		shouldPersistDelete = false
	}
	var deleteErr error
	cleanupReason := "auth_removed"
	if shouldPersistDelete {
		deleteStore := m.storage.backend.Delete
		if generation := authfileguard.DeleteGenerationFromContext(ctx); generation != nil && strings.TrimSpace(generation.ExpectedHash()) != "" {
			conditionalStore, ok := m.storage.backend.(SourceConditionalDeleteStore)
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
	if current, ok := m.credentials.lookup(id); ok && current == deletedRuntime {
		m.beginAuthInstanceCleanupLocked(id)
		m.removeAuthLocked(id)
		if !shouldPersistDelete {
			m.credentials.invalidateDeletedLocked(deleted)
		}
		removed = true
	}
	if shouldPersistDelete {
		if deleteErr == nil {
			m.credentials.recordPersistedAuthDeleteLocked(id)
		} else {
			m.credentials.markChatGPTWebDependencyIndexDirtyLocked()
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
	defer m.NotifyRegionConsumer(id)
	m.finishAuthSessionCleanup(id, deleted, cleanupReason, nil)
	return true, deleteErr
}

// DeleteWithOperation retires an auth, runs a backing-store deletion while the
// auth persistence key is locked, and removes the runtime entry only on success.
func (m *Manager) DeleteWithOperation(ctx context.Context, id string, operation func(context.Context) error) error {
	return m.deleteWithOperation(ctx, id, operation, true)
}

// DeleteWithOperationFailClosed keeps the runtime auth removed when a backing
// deletion is rolled back. It is intended for credentials that must not become
// executable again even when their historical backing file remains.
func (m *Manager) DeleteWithOperationFailClosed(ctx context.Context, id string, operation func(context.Context) error) error {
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
	if existing := m.credentials.get(id); existing != nil {
		current = existing
		deleted = existing.Clone()
		m.beginAuthInstanceCleanupLocked(id)
	}
	m.mu.Unlock()

	errOperation := operation(ctx)
	outcome := DeleteOutcomeCommitted
	if errOperation != nil {
		outcome, _ = DeleteOutcomeFromError(errOperation)
	}
	removed := m.finalizeCredentialDeletion(id, current, deleted, outcome, restoreOnRollback, errOperation)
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
		defer m.NotifyRegionConsumer(id)
		reason := "auth_delete_uncertain"
		switch outcome {
		case DeleteOutcomeRolledBack:
			reason = "auth_delete_rolled_back"
		case DeleteOutcomeCommitted:
			reason = "auth_removed"
		}
		m.finishAuthSessionCleanup(id, deleted, reason, nil)
	}
	if outcome == DeleteOutcomeCommitted {
		return orderErr
	}
	if orderErr != nil {
		return errors.Join(errOperation, orderErr)
	}
	return errOperation
}

// A rollback may restore the latest runtime metadata, but must allocate a
// fresh instance so outstanding work cannot write into the new generation.
func (m *Manager) finalizeCredentialDeletion(id string, current, deleted *Auth, outcome DeleteOutcome, restoreOnRollback bool, err error) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	removed := false
	if current != nil && m.credentials.get(id) == current {
		if outcome == DeleteOutcomeRolledBack && restoreOnRollback {
			restored := current.Clone()
			restored.installationID = uuid.NewString()
			restored.requestRefreshFamilyID = uuid.NewString()
			restored.instanceID = uuid.NewString()
			restored.instanceState = m.newCredentialInstanceLocked(restored)
			m.installAuthLocked(id, restored)
		} else {
			m.removeAuthLocked(id)
			removed = true
		}
	}
	switch outcome {
	case DeleteOutcomeCommitted:
		m.credentials.recordPersistedAuthDeleteLocked(id)
	case DeleteOutcomeRolledBack:
		if persistedAuthIndexConflict(err) {
			m.credentials.markChatGPTWebDependencyIndexDirtyLocked()
		} else if !restoreOnRollback && deleted != nil {
			m.credentials.invalidateDeletedLocked(deleted)
		}
	default:
		m.credentials.markChatGPTWebDependencyIndexDirtyLocked()
	}
	return removed
}
