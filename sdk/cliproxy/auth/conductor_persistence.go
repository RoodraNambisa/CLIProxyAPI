package auth

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	log "github.com/sirupsen/logrus"
)

func (m *Manager) shouldPersistAuth(ctx context.Context, auth *Auth) bool {
	if m == nil || m.storage.backend == nil || auth == nil {
		return false
	}
	if shouldSkipPersist(ctx) {
		return false
	}
	if authIsRuntimeOnly(auth) {
		return false
	}
	if auth.Metadata == nil {
		return false
	}
	return true
}

func authIsRuntimeOnly(auth *Auth) bool {
	if auth == nil || auth.Attributes == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(auth.Attributes["runtime_only"]), "true")
}

// persistWithoutLock publishes a durable snapshot for mutations that keep
// their own runtime installation. A new installation publishes both views
// together in publishCredential instead.
func (m *Manager) persistWithoutLock(ctx context.Context, a *Auth, syncHash bool) error {
	var before savedSource
	if syncHash && a != nil {
		before = sourceBeforeSave(a)
	}
	saved, err := m.writeCredentialStore(ctx, a, false)
	if err == nil && saved {
		m.editCredentials().saved(a, before)
	}
	return err
}

// writeCredentialStore finishes both durable steps before the caller can
// update the directory. Its caller serializes writes to the same identity.
func (m *Manager) writeCredentialStore(ctx context.Context, a *Auth, createOnly bool) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil {
		return false, nil
	}
	if _, conditional := SourceHashSavePrecondition(ctx); conditional && m.shouldPersistAuth(ctx, a) && !m.SupportsSourceConditionalSave() {
		return false, NewSaveOutcomeError(SaveOutcomeRolledBack, errors.New("auth store does not support source-conditional save"))
	}
	if err := prepareAuthSettings(a); err != nil {
		return false, err
	}
	if err := ValidateAuthWeight(a); err != nil {
		return false, err
	}
	persist := m.shouldPersistAuth(ctx, a)
	order := m.FillOrderSupported()
	var previous, durable *Auth
	var rollback func(context.Context) error
	saveCtx := ctx
	if order {
		if trusted, _ := ctx.Value(trustedFillRefreshKey{}).(bool); trusted {
			previous, _ = m.GetByID(a.ID)
		}
		if store, ok := m.storage.backend.(SaveRollbackStore); persist && ok {
			saveCtx, rollback = store.WithSaveRollback(ctx)
		} else if persist && !createOnly {
			var err error
			durable, err = m.credentialRollbackRecord(ctx, a.ID)
			if err != nil {
				return false, NewSaveOutcomeError(SaveOutcomeRolledBack, err)
			}
		}
	}
	if persist {
		if err := m.saveRecord(saveCtx, a, createOnly); err != nil {
			return false, err
		}
	}
	if !order {
		return persist, nil
	}
	err := m.commitFillOrder(ctx, previous, a)
	if err == nil || !persist {
		return persist, err
	}
	return false, m.compensateCredentialSave(ctx, a, durable, rollback, err)
}

func (m *Manager) compensateCredentialSave(ctx context.Context, written, durable *Auth, rollback func(context.Context) error, cause error) error {
	// Cancellation after the primary write must not prevent cleanup.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if rollback == nil {
		return m.rollbackCredential(cleanup, written, durable, cause)
	}
	err := rollback(cleanup)
	// The generation replaced under the store lock may be newer than the index.
	m.MarkChatGPTWebDependencyIndexDirty()
	if err != nil {
		return NewSaveOutcomeError(SaveOutcomeUncertain, errors.Join(cause, err))
	}
	return NewSaveOutcomeError(SaveOutcomeRolledBack, cause)
}

// The persisted index owns immutable copies of storage records. Keep the
// reference for the duration of this mutation and only clone it on failure.
// A runtime-only overlay is never a valid rollback image.
func (m *Manager) credentialRollbackRecord(ctx context.Context, id string) (*Auth, error) {
	stored, complete := m.readCredentials().storedGeneration(id)
	if complete {
		return stored, nil
	}
	if expected, ok := SourceHashSavePrecondition(ctx); ok && stored != nil && authSourceHash(stored) == expected {
		return stored, nil
	}
	// An invalidated index cannot prove absence. A mutation may already hold
	// the store barrier in shared mode, so never upgrade it for this lookup.
	records, err := m.storage.backend.List(ctx)
	if err != nil {
		return nil, err
	}
	for _, a := range records {
		if a != nil && strings.TrimSpace(a.ID) == id {
			return a, nil
		}
	}
	return nil, nil
}

// Store adapters distinguish a durable write with a cleanup warning from
// a failed write. Only uncertain results and conflicts invalidate the index.
func (m *Manager) saveRecord(ctx context.Context, a *Auth, createOnly bool) error {
	save := m.storage.backend.Save
	if createOnly {
		store, ok := m.storage.backend.(ConditionalCreateStore)
		if !ok {
			return errors.New("auth store does not support conditional create")
		}
		save = store.SaveIfAbsent
	}
	_, err := save(authfileguard.WithManagerOwnedPersistence(ctx), a)
	if err == nil {
		return nil
	}
	outcome, explicit := SaveOutcomeFromError(err)
	if explicit && outcome == SaveOutcomeCommitted {
		log.WithField("auth_id", a.ID).Warn("auth save committed with cleanup warning")
		return nil
	}
	if !explicit || outcome == SaveOutcomeUncertain || persistedAuthIndexConflict(err) {
		m.MarkChatGPTWebDependencyIndexDirty()
	}
	if !createOnly || explicit {
		return err
	}
	if errors.Is(err, ErrAuthAlreadyExists) {
		return NewSaveOutcomeError(SaveOutcomeRolledBack, err)
	}
	return NewSaveOutcomeError(SaveOutcomeUncertain, err)
}

func (m *Manager) rollbackCredential(ctx context.Context, written, previous *Auth, cause error) error {
	hash := authSourceHash(written)
	var err error
	if previous != nil {
		previous = previous.Clone()
		before := sourceBeforeSave(previous)
		err = m.saveRecord(WithSourceHashSavePrecondition(ctx, hash), previous, false)
		if err == nil {
			m.editCredentials().saved(previous, before)
		}
	} else {
		if store, ok := m.storage.backend.(SourceConditionalDeleteStore); ok && hash != "" {
			err = store.DeleteIfSourceHashMatches(ctx, written.ID, hash)
		} else {
			err = m.storage.backend.Delete(ctx, written.ID)
		}
		if outcome, known := DeleteOutcomeFromError(err); known && outcome == DeleteOutcomeCommitted {
			err = nil
		}
		if err == nil {
			m.mu.Lock()
			m.credentials.recordPersistedAuthDeleteLocked(written.ID)
			m.mu.Unlock()
		}
	}
	if err != nil {
		m.MarkChatGPTWebDependencyIndexDirty()
		return NewSaveOutcomeError(SaveOutcomeUncertain, errors.Join(cause, err))
	}
	return NewSaveOutcomeError(SaveOutcomeRolledBack, cause)
}

func (m *Manager) snapshotCurrentAuthForPersistence(ctx context.Context, current *Auth) (*Auth, error) {
	if m == nil || current == nil {
		return nil, nil
	}
	id := strings.TrimSpace(current.ID)
	if id == "" {
		return nil, nil
	}
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, id)
	if errLock != nil {
		return nil, errLock
	}
	defer unlockPersist()

	return m.snapshotCurrentAuthForPersistenceLocked(ctx, current)
}

func (m *Manager) snapshotCurrentAuthForPersistenceLocked(ctx context.Context, current *Auth) (*Auth, error) {
	if m == nil || current == nil {
		return nil, nil
	}
	id := strings.TrimSpace(current.ID)
	if id == "" {
		return nil, nil
	}
	snapshot, ok := m.GetByID(id)
	if !ok || snapshot == nil {
		return nil, nil
	}

	persistCtx := ctx
	if expectedSourceHash := authSourceHash(snapshot); expectedSourceHash != "" && m.SupportsSourceConditionalSave() {
		persistCtx = WithSourceHashSavePrecondition(persistCtx, expectedSourceHash)
	}
	if err := m.persistWithoutLock(persistCtx, snapshot, true); err != nil {
		return nil, err
	}
	return snapshot, nil
}
