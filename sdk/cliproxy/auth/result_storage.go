package auth

import (
	"context"
	"sort"
	"strings"
	"time"
)

// A queue item contains a credential ID and generation, never a mutable
// credential or store. Re-read the authoritative version after admission.
type resultStorage interface {
	writeLatestResult(context.Context, string) resultWrite
	dirtyResultPersistenceAuthIDs(int, map[string]struct{}) ([]string, bool)
}

type resultWrite struct {
	persisted, terminal bool
	elapsed             time.Duration
	err                 error
}

func (m *Manager) writeLatestResult(ctx context.Context, id string) resultWrite {
	for {
		admission := m.refresh.persistence.Load()
		reservation, err := admission.acquireContext(ctx, RefreshPersistencePriorityMaintenance, id)
		if err != nil {
			return resultWrite{err: err}
		}
		persistCtx := reservation.context(ctx)
		if m.outcomes.beforeLock != nil {
			m.outcomes.beforeLock(id)
		}
		unlock, err := m.lockAuthIDMutationContext(persistCtx, id)
		if err != nil {
			reservation.release()
			return resultWrite{err: err}
		}
		if m.refresh.persistence.Load() != admission {
			unlock()
			reservation.release()
			continue
		}
		result := m.writeAdmittedResult(persistCtx, id)
		unlock()
		reservation.release()
		return result
	}
}

func (m *Manager) writeAdmittedResult(ctx context.Context, id string) resultWrite {
	snapshot := m.currentResultPersistenceSnapshot(id)
	if snapshot == nil || !isNativeChatGPTWebCredentialAuth(snapshot) || !m.shouldPersistAuth(ctx, snapshot) {
		return resultWrite{}
	}
	expected := authSourceHash(snapshot)
	if expected == "" {
		return resultWrite{terminal: true}
	}
	needed, err := resultMetadataPersistenceNeeded(snapshot, expected)
	if err != nil {
		return resultWrite{terminal: true, err: err}
	}
	if !needed {
		return resultWrite{}
	}
	if m.SupportsSourceConditionalSave() {
		ctx = WithSourceHashSavePrecondition(ctx, expected)
	}
	started := time.Now()
	err = m.persistWithoutLock(ctx, snapshot, true)
	return resultWrite{persisted: err == nil, err: err, elapsed: time.Since(started)}
}

func resultMetadataPersistenceNeeded(auth *Auth, expectedSourceHash string) (bool, error) {
	raw, errRaw := CanonicalMetadataBytes(auth)
	if errRaw != nil {
		return false, errRaw
	}
	if len(raw) == 0 {
		return false, nil
	}
	return !SourceHashMatchesBytes(expectedSourceHash, raw), nil
}

func (m *Manager) canPersistResultAsynchronously(result Result) bool {
	if m == nil || m.outcomes.writer == nil || strings.TrimSpace(result.AuthID) == "" {
		return false
	}
	m.mu.RLock()
	current := m.credentials.get(result.AuthID)
	_, conditional := m.storage.backend.(SourceConditionalSaveStore)
	eligible := current != nil &&
		isNativeChatGPTWebCredentialAuth(current) &&
		strings.EqualFold(strings.TrimSpace(result.Provider), "chatgpt-web") &&
		authSourceHash(current) != "" &&
		conditional
	m.mu.RUnlock()
	return eligible
}

func (m *Manager) snapshotResultStateForPersistence(ctx context.Context, authID string, asynchronous bool) *Auth {
	if m == nil || strings.TrimSpace(authID) == "" {
		return nil
	}
	m.syncCooldownStatus(authID)
	if asynchronous {
		m.mu.RLock()
		current := m.credentials.get(authID)
		var snapshot *Auth
		if current != nil {
			snapshot = current.Clone()
		}
		m.mu.RUnlock()
		if snapshot != nil && m.outcomes.writer != nil {
			m.outcomes.writer.enqueue(authID)
		}
		return snapshot
	}
	snapshot, errPersist := m.snapshotCurrentAuthForPersistenceLocked(ctx, &Auth{ID: authID})
	if errPersist != nil {
		return nil
	}
	return snapshot
}

func (m *Manager) currentResultPersistenceSnapshot(authID string) *Auth {
	if m == nil {
		return nil
	}
	unlockResult := m.outcomes.lockMutation(authID)
	defer unlockResult()
	snapshot, _ := m.GetByID(authID)
	return snapshot
}

func (m *Manager) upsertCurrentResultAuthState(snapshot *Auth) {
	if m == nil || m.scheduler == nil || snapshot == nil {
		return
	}
	m.mu.RLock()
	current := m.credentials.get(snapshot.ID)
	currentSnapshot := current != nil &&
		current.installationID == snapshot.installationID && current.routingMetadataVersion == snapshot.routingMetadataVersion &&
		current.instanceID == snapshot.instanceID &&
		current.instanceState == snapshot.instanceState &&
		!current.UpdatedAt.After(snapshot.UpdatedAt)
	if currentSnapshot {
		m.scheduler.upsertAuthState(snapshot)
	}
	m.mu.RUnlock()
}

func (m *Manager) dirtyResultPersistenceAuthIDs(limit int, tracked map[string]struct{}) ([]string, bool) {
	if m == nil || limit <= 0 {
		return nil, false
	}
	m.mu.RLock()
	ids := make([]string, 0, m.credentials.count())
	for authID, auth := range m.credentials.all {
		if auth != nil && isNativeChatGPTWebCredentialAuth(auth) && authSourceHash(auth) != "" {
			ids = append(ids, authID)
		}
	}
	m.mu.RUnlock()
	sort.Strings(ids)
	dirty := make([]string, 0, min(limit, len(ids)))
	for _, authID := range ids {
		if _, alreadyTracked := tracked[authID]; alreadyTracked {
			continue
		}
		snapshot := m.currentResultPersistenceSnapshot(authID)
		if snapshot == nil {
			continue
		}
		needed, errNeeded := resultMetadataPersistenceNeeded(snapshot, authSourceHash(snapshot))
		if errNeeded != nil || !needed {
			continue
		}
		if len(dirty) >= limit {
			return dirty, true
		}
		dirty = append(dirty, authID)
	}
	return dirty, false
}
