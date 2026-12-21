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

func (m *Manager) deleteRetainedCodexSourceIfOrphan(ctx context.Context, source retainedSource) (bool, error) {
	reader := m.readCredentials()
	return m.removeCredential(ctx, source.id, &Auth{Provider: "codex"}, func(locked context.Context, store Store, current *Auth) (removalPlan, error) {
		if current == nil || current.ManagementEditRevision() != source.revision {
			return removalPlan{}, nil
		}
		return orphanRemoval(locked, store, reader, current, source.uid)
	})
}

// Read the persisted graph and active reservations before deciding whether
// to delete. A persisted dependency takes precedence over its runtime copy.
func orphanRemoval(ctx context.Context, store Store, reader credentialReader, current *Auth, sourceUID string) (removalPlan, error) {
	if current == nil || !ChatGPTWebAuthRetainedForDependents(current) || ChatGPTWebCredentialUID(current) != sourceUID {
		return removalPlan{}, nil
	}
	if store == nil {
		return removalPlan{}, errors.New("auth store is unavailable")
	}
	sourceID := current.ID
	persistedAuths, errList := store.List(ctx)
	if errList != nil {
		return removalPlan{}, fmt.Errorf("list persisted auth dependencies: %w", errList)
	}
	group, reservationSource := reader.dependencyGroup(current, persistedAuths, sourceUID)
	graph := BuildChatGPTWebDependencyGraph(group)
	dependents, ambiguous := graph.DependentsForSource(current)
	if ambiguous {
		return removalPlan{}, fmt.Errorf("retained codex auth %s has a duplicate credential UID", sourceID)
	}
	if len(dependents) > 0 {
		return removalPlan{}, nil
	}

	if len(ChatGPTWebActiveDependencyReservations(reservationSource, time.Now())) > 0 {
		return removalPlan{}, nil
	}

	expectedHash := authSourceHash(current)
	if expectedHash == "" {
		return removalPlan{}, fmt.Errorf("retained codex auth %s has no source generation", sourceID)
	}
	return conditionalRemoval(store, sourceID, expectedHash)
}

// Persisted entries shadow runtime entries even if an edit removed the
// original link. Copy only members of this group outside the read lock.
func (r credentialReader) dependencyGroup(source *Auth, stored []*Auth, uid string) ([]*Auth, *Auth) {
	relevant := func(a *Auth) bool { return ChatGPTWebCredentialUID(a) == uid || ChatGPTWebLinkedSourceUID(a) == uid }
	byID := make(map[string]*Auth, len(stored))
	for _, a := range stored {
		if a != nil && strings.TrimSpace(a.ID) != "" {
			byID[a.ID] = a
		}
	}
	var group []*Auth
	for _, a := range byID {
		if relevant(a) {
			group = append(group, a.Clone())
		}
	}
	reservation := source
	if current := byID[source.ID]; current != nil {
		reservation = current
	}
	r.guard.RLock()
	defer r.guard.RUnlock()
	for id, a := range r.directory.all {
		if byID[id] == nil && a != nil && relevant(a) {
			group = append(group, a.Clone())
		}
	}
	return group, reservation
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
