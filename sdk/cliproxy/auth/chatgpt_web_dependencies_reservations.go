package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ReserveChatGPTWebDependent conditionally records an in-flight linked Web
// credential before it is persisted. The source hash CAS makes source deletion
// and linked credential creation mutually exclusive across processes.
func (m *Manager) ReserveChatGPTWebDependent(ctx context.Context, expectedSource *Auth, dependentID, dependentCredentialUID string, now time.Time) (*Auth, ChatGPTWebDependencyReservation, error) {
	var empty ChatGPTWebDependencyReservation
	if m == nil || expectedSource == nil || !strings.EqualFold(strings.TrimSpace(expectedSource.Provider), "codex") {
		return nil, empty, errors.New("codex source credential is unavailable")
	}
	dependentID = strings.TrimSpace(dependentID)
	dependentCredentialUID = strings.TrimSpace(dependentCredentialUID)
	if dependentID == "" || dependentCredentialUID == "" {
		return nil, empty, errors.New("linked Web credential identity is incomplete")
	}
	if ChatGPTWebAuthRetainedForDependents(expectedSource) {
		return nil, empty, errors.New("codex source credential is pending deletion")
	}
	now = now.UTC()
	reservation := ChatGPTWebDependencyReservation{
		ID:            uuid.NewString(),
		AuthID:        dependentID,
		CredentialUID: dependentCredentialUID,
		ExpiresAt:     now.Add(chatGPTWebDependencyReservationTTL).Format(time.RFC3339Nano),
	}
	updated := addChatGPTWebDependencyReservation(expectedSource, reservation, now)
	installed, current, errUpdate := m.UpdateIfCurrentSourceHash(ctx, expectedSource, updated)
	if errUpdate != nil {
		return nil, empty, errUpdate
	}
	if !current || installed == nil {
		return nil, empty, errors.New("codex source credential changed before dependency reservation")
	}
	return installed, reservation, nil
}

// RenewChatGPTWebDependentReservation extends an in-flight conversion lease.
// The source-hash CAS prevents a renewal from recreating a deleted or replaced
// source credential.
func (m *Manager) RenewChatGPTWebDependentReservation(ctx context.Context, sourceID, sourceUID string, reservation ChatGPTWebDependencyReservation, now time.Time) (*Auth, ChatGPTWebDependencyReservation, error) {
	if m == nil {
		return nil, ChatGPTWebDependencyReservation{}, errors.New("auth manager is unavailable")
	}
	sourceID = strings.TrimSpace(sourceID)
	sourceUID = strings.TrimSpace(sourceUID)
	if sourceID == "" || sourceUID == "" || strings.TrimSpace(reservation.AuthID) == "" || strings.TrimSpace(reservation.CredentialUID) == "" {
		return nil, ChatGPTWebDependencyReservation{}, errors.New("dependency reservation identity is incomplete")
	}
	now = now.UTC()
	for range 3 {
		current, exists := m.GetByID(sourceID)
		if !exists || current == nil || !strings.EqualFold(strings.TrimSpace(current.Provider), "codex") ||
			ChatGPTWebCredentialUID(current) != sourceUID || ChatGPTWebAuthRetainedForDependents(current) {
			return nil, ChatGPTWebDependencyReservation{}, errors.New("codex source credential changed before dependency reservation renewal")
		}
		updated, renewed, found := renewChatGPTWebDependencyReservation(current, reservation, now)
		if !found {
			return nil, ChatGPTWebDependencyReservation{}, errors.New("dependency reservation disappeared before renewal")
		}
		installed, stillCurrent, errUpdate := m.UpdateIfCurrentSourceHash(ctx, current, updated)
		if errUpdate != nil {
			if outcome, explicit := SaveOutcomeFromError(errUpdate); explicit && outcome == SaveOutcomeRolledBack {
				continue
			}
			return nil, ChatGPTWebDependencyReservation{}, errUpdate
		}
		if stillCurrent && installed != nil {
			return installed, renewed, nil
		}
	}
	return nil, ChatGPTWebDependencyReservation{}, errors.New("codex source credential changed while renewing dependency reservation")
}

// FinalizeChatGPTWebDependentReservation removes the exact conversion lease.
// Unlike best-effort release, an expired or missing reservation is an error so
// the caller cannot report success after the source was concurrently deleted.
func (m *Manager) FinalizeChatGPTWebDependentReservation(ctx context.Context, sourceID, sourceUID string, reservation ChatGPTWebDependencyReservation, now time.Time) error {
	if m == nil {
		return errors.New("auth manager is unavailable")
	}
	sourceID = strings.TrimSpace(sourceID)
	sourceUID = strings.TrimSpace(sourceUID)
	if sourceID == "" || sourceUID == "" || strings.TrimSpace(reservation.AuthID) == "" || strings.TrimSpace(reservation.CredentialUID) == "" {
		return errors.New("dependency reservation identity is incomplete")
	}
	now = now.UTC()
	for range 3 {
		current, exists := m.GetByID(sourceID)
		if !exists || current == nil || !strings.EqualFold(strings.TrimSpace(current.Provider), "codex") ||
			ChatGPTWebCredentialUID(current) != sourceUID {
			return errors.New("codex source credential changed before dependency reservation finalization")
		}
		if !chatGPTWebActiveDependencyReservationExists(current, reservation, now) {
			return errors.New("dependency reservation expired or disappeared before finalization")
		}
		updated, removed := removeExactChatGPTWebDependencyReservation(current, reservation, now)
		if !removed {
			return errors.New("dependency reservation disappeared before finalization")
		}
		installed, stillCurrent, errUpdate := m.UpdateIfCurrentSourceHash(ctx, current, updated)
		if errUpdate != nil {
			if outcome, explicit := SaveOutcomeFromError(errUpdate); explicit && outcome == SaveOutcomeRolledBack {
				continue
			}
			return errUpdate
		}
		if stillCurrent && installed != nil {
			return nil
		}
	}
	return errors.New("codex source credential changed while finalizing dependency reservation")
}

// ReleaseChatGPTWebDependentReservation removes a completed or abandoned
// conversion reservation. A failed release is safe because the reservation
// expires and the persisted Web credential remains the dependency authority.
func (m *Manager) ReleaseChatGPTWebDependentReservation(ctx context.Context, sourceID, sourceUID string, reservation ChatGPTWebDependencyReservation, now time.Time) error {
	if m == nil {
		return nil
	}
	sourceID = strings.TrimSpace(sourceID)
	sourceUID = strings.TrimSpace(sourceUID)
	if sourceID == "" || sourceUID == "" || strings.TrimSpace(reservation.AuthID) == "" || strings.TrimSpace(reservation.CredentialUID) == "" {
		return nil
	}
	now = now.UTC()
	for range 3 {
		current, exists := m.GetByID(sourceID)
		if !exists || current == nil {
			return errors.New("codex source credential disappeared before dependency reservation release")
		}
		if !strings.EqualFold(strings.TrimSpace(current.Provider), "codex") || ChatGPTWebCredentialUID(current) != sourceUID {
			return errors.New("codex source credential identity changed before dependency reservation release")
		}
		updated, removed := removeExactChatGPTWebDependencyReservation(current, reservation, now)
		if !removed {
			return nil
		}
		installed, stillCurrent, errUpdate := m.UpdateIfCurrentSourceHash(ctx, current, updated)
		if errUpdate != nil {
			if outcome, explicit := SaveOutcomeFromError(errUpdate); explicit && outcome == SaveOutcomeRolledBack {
				continue
			}
			return errUpdate
		}
		if stillCurrent && installed != nil {
			return nil
		}
	}
	return errors.New("codex source credential changed while releasing dependency reservation")
}

func (m *Manager) deleteRetainedCodexSourceIfOrphan(ctx context.Context, sourceID, sourceUID string) (bool, error) {
	lockedCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, sourceID, &Auth{Provider: "codex"}, false)
	if errDependency != nil {
		return false, errDependency
	}
	ctx = lockedCtx
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, sourceID)
	if errLock != nil {
		unlockDependency()
		return false, errLock
	}

	m.mu.RLock()
	currentRuntime := m.credentials.get(sourceID)
	var current *Auth
	if currentRuntime != nil {
		current = currentRuntime.Clone()
	}
	runtimeAuths := make([]*Auth, 0, m.credentials.count())
	for _, auth := range m.credentials.all {
		if auth != nil {
			runtimeAuths = append(runtimeAuths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	if current == nil || !ChatGPTWebAuthRetainedForDependents(current) || ChatGPTWebCredentialUID(current) != sourceUID {
		unlockPersist()
		unlockDependency()
		return false, nil
	}
	if m.storage.backend == nil {
		unlockPersist()
		unlockDependency()
		return false, errors.New("auth store is unavailable")
	}
	persistedAuths, errList := m.storage.backend.List(ctx)
	if errList != nil {
		unlockPersist()
		unlockDependency()
		return false, fmt.Errorf("list persisted auth dependencies: %w", errList)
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
		if _, persisted := byID[auth.ID]; !persisted {
			byID[auth.ID] = auth
		}
	}
	auths := make([]*Auth, 0, len(byID))
	for _, auth := range byID {
		auths = append(auths, auth)
	}
	graph := BuildChatGPTWebDependencyGraph(auths)
	dependents, ambiguous := graph.DependentsForSource(current)
	if ambiguous {
		unlockPersist()
		unlockDependency()
		return false, fmt.Errorf("retained codex auth %s has a duplicate credential UID", sourceID)
	}
	if len(dependents) > 0 {
		unlockPersist()
		unlockDependency()
		return false, nil
	}
	reservationSource := byID[sourceID]
	if reservationSource == nil {
		reservationSource = current
	}
	if len(ChatGPTWebActiveDependencyReservations(reservationSource, time.Now())) > 0 {
		unlockPersist()
		unlockDependency()
		return false, nil
	}
	store, ok := m.storage.backend.(SourceConditionalDeleteStore)
	if !ok || store == nil {
		unlockPersist()
		unlockDependency()
		return false, errors.New("auth store does not support source-conditional deletion")
	}
	expectedHash := authSourceHash(current)
	if expectedHash == "" {
		unlockPersist()
		unlockDependency()
		return false, fmt.Errorf("retained codex auth %s has no source generation", sourceID)
	}
	errDelete := store.DeleteIfSourceHashMatches(ctx, sourceID, expectedHash)
	if errDelete != nil {
		if outcome, explicit := DeleteOutcomeFromError(errDelete); !explicit || outcome != DeleteOutcomeCommitted {
			m.MarkChatGPTWebDependencyIndexDirty()
			unlockPersist()
			unlockDependency()
			return false, errDelete
		}
	}

	removed := false
	m.mu.Lock()
	if m.credentials.get(sourceID) == currentRuntime {
		m.beginAuthInstanceCleanupLocked(sourceID)
		m.removeAuthLocked(sourceID)
		removed = true
	}
	m.credentials.recordPersistedAuthDeleteLocked(sourceID)
	m.mu.Unlock()
	orderErr := m.forgetFillOrderAfterDelete(sourceID)
	if removed {
		m.cleanupRemovedAuthRuntimeStateAfterQuarantine(sourceID)
	}
	unlockPersist()
	unlockDependency()
	if removed {
		m.finishAuthSessionCleanup(sourceID, current, "auth_removed", nil)
	}
	return removed, orderErr
}

func markCodexAuthRetainedForDependents(auth *Auth, now time.Time) *Auth {
	if auth == nil {
		return nil
	}
	updated := auth.Clone()
	if updated.Metadata == nil {
		updated.Metadata = make(map[string]any)
	}
	if !ChatGPTWebAuthRetainedForDependents(auth) {
		updated.Metadata[chatGPTWebDeletionPreviousDisabledKey] = auth.Disabled
		updated.Metadata[chatGPTWebDeletionRequestedAtKey] = now.UTC().Format(time.RFC3339Nano)
	}
	updated.Metadata[chatGPTWebDeletionStateKey] = ChatGPTWebDeletionStateRetained
	updated.Metadata["disabled"] = true
	updated.Disabled = true
	updated.Status = StatusDisabled
	updated.StatusMessage = ChatGPTWebDeletionStateRetained
	updated.UpdatedAt = now.UTC()
	return updated
}

// RetainCodexAuthForChatGPTWebDependents marks a source as non-routable while preserving it for linked refreshes.
func RetainCodexAuthForChatGPTWebDependents(auth *Auth, now time.Time) *Auth {
	return markCodexAuthRetainedForDependents(auth, now)
}

// RestoreCodexAuthFromChatGPTWebRetention clears the dependency-retained deletion state.
func RestoreCodexAuthFromChatGPTWebRetention(auth *Auth, now time.Time) (*Auth, bool) {
	if !ChatGPTWebAuthRetainedForDependents(auth) {
		return auth, false
	}
	updated := auth.Clone()
	previousDisabled, _ := updated.Metadata[chatGPTWebDeletionPreviousDisabledKey].(bool)
	delete(updated.Metadata, chatGPTWebDeletionStateKey)
	delete(updated.Metadata, chatGPTWebDeletionRequestedAtKey)
	delete(updated.Metadata, chatGPTWebDeletionPreviousDisabledKey)
	updated.Metadata["disabled"] = previousDisabled
	updated.Disabled = previousDisabled
	if previousDisabled {
		updated.Status = StatusDisabled
		updated.StatusMessage = "disabled"
	} else if updated.Unavailable {
		updated.Status = StatusError
		updated.StatusMessage = ""
	} else {
		updated.Status = StatusActive
		updated.StatusMessage = ""
	}
	updated.UpdatedAt = now.UTC()
	return updated, true
}
