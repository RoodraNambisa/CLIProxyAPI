package auth

import (
	"context"
	"errors"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	log "github.com/sirupsen/logrus"
)

func (m *Manager) persist(ctx context.Context, auth *Auth) error {
	if m == nil || auth == nil {
		return nil
	}
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, auth.ID)
	if errLock != nil {
		return errLock
	}
	defer unlockPersist()
	return m.persistWithoutLock(ctx, auth, true)
}

func (m *Manager) shouldPersistAuth(ctx context.Context, auth *Auth) bool {
	if m == nil || m.store == nil || auth == nil {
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

func (m *Manager) persistAuthWithoutLock(ctx context.Context, auth *Auth, syncCurrentHash bool) error {
	if errRules := prepareAuthSettings(auth); errRules != nil {
		return errRules
	}
	if errWeight := ValidateAuthWeight(auth); errWeight != nil {
		return errWeight
	}
	if !m.shouldPersistAuth(ctx, auth) {
		return nil
	}
	_, err := m.store.Save(authfileguard.WithManagerOwnedPersistence(ctx), auth)
	if err != nil {
		outcome, explicit := SaveOutcomeFromError(err)
		if explicit && outcome == SaveOutcomeCommitted {
			log.WithField("auth_id", auth.ID).Warn("auth save committed with cleanup warning")
		} else {
			if !explicit || outcome == SaveOutcomeUncertain || persistedAuthIndexConflict(err) {
				m.MarkChatGPTWebDependencyIndexDirty()
			}
			return err
		}
	}
	if syncCurrentHash {
		m.syncRuntimeSourceHash(auth)
	}
	m.recordPersistedAuthSave(auth)
	return nil
}

func (m *Manager) persistNewAuthWithoutLock(ctx context.Context, auth *Auth) error {
	if errRules := prepareAuthSettings(auth); errRules != nil {
		return errRules
	}
	if errWeight := ValidateAuthWeight(auth); errWeight != nil {
		return errWeight
	}
	if !m.shouldPersistAuth(ctx, auth) {
		return nil
	}
	store, ok := m.store.(ConditionalCreateStore)
	if !ok {
		return errors.New("auth store does not support conditional create")
	}
	_, err := store.SaveIfAbsent(authfileguard.WithManagerOwnedPersistence(ctx), auth)
	if err == nil {
		m.recordPersistedAuthSave(auth)
		return nil
	}
	if outcome, explicit := SaveOutcomeFromError(err); explicit {
		if outcome == SaveOutcomeCommitted {
			log.WithField("auth_id", auth.ID).Warn("auth create committed with cleanup warning")
			m.recordPersistedAuthSave(auth)
			return nil
		}
		if outcome == SaveOutcomeUncertain || persistedAuthIndexConflict(err) {
			m.MarkChatGPTWebDependencyIndexDirty()
		}
		return err
	}
	if errors.Is(err, ErrAuthAlreadyExists) {
		m.MarkChatGPTWebDependencyIndexDirty()
		return NewSaveOutcomeError(SaveOutcomeRolledBack, err)
	}
	m.MarkChatGPTWebDependencyIndexDirty()
	return NewSaveOutcomeError(SaveOutcomeUncertain, err)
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
	m.mu.RLock()
	latest, ok := m.credentials.lookup(id)
	if !ok || latest == nil {
		m.mu.RUnlock()
		return nil, nil
	}
	snapshot := latest.Clone()
	m.mu.RUnlock()

	persistCtx := ctx
	if expectedSourceHash := authSourceHash(snapshot); expectedSourceHash != "" && m.SupportsSourceConditionalSave() {
		persistCtx = WithSourceHashSavePrecondition(persistCtx, expectedSourceHash)
	}
	if err := m.persistWithoutLock(persistCtx, snapshot, true); err != nil {
		return nil, err
	}
	return snapshot, nil
}
