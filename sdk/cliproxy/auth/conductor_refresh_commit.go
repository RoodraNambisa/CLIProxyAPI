package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

func (m *Manager) applyRefreshedAuthDurably(
	ctx context.Context,
	provider string,
	expected *Auth,
	refreshBaseline *Auth,
	updated *Auth,
	pendingUntil time.Time,
) (*Auth, error) {
	if !strings.EqualFold(strings.TrimSpace(provider), "chatgpt-web") {
		return m.applyRefreshedAuth(ctx, expected, refreshBaseline, updated, pendingUntil)
	}
	if m == nil || expected == nil || updated == nil || expected.ID == "" {
		return nil, nil
	}
	return m.commitChatGPTWebRefreshDurably(ctx, expected, updated, pendingUntil, func(commitCtx context.Context) (*Auth, error) {
		return m.applyRefreshedAuth(commitCtx, expected, refreshBaseline, updated, pendingUntil)
	})
}

func (m *Manager) commitChatGPTWebRefreshDurably(
	ctx context.Context,
	expected *Auth,
	updated *Auth,
	pendingUntil time.Time,
	commit func(context.Context) (*Auth, error),
) (*Auth, error) {
	if m == nil || expected == nil || updated == nil || expected.ID == "" || commit == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	priority := RefreshPersistencePriorityMaintenance
	if unauthorized, _ := ctx.Value(chatGPTWebUnauthorizedRefreshContextKey{}).(bool); unauthorized {
		priority = RefreshPersistencePrioritySession
	} else if ChatGPTWebImportIntent(updated, ChatGPTWebImportSessionIntent) {
		priority = RefreshPersistencePriorityImport
	}
	baseCtx := context.WithValue(ctx, refreshPersistenceReservationContextKey{}, (*refreshPersistenceReservation)(nil))
	baseCtx = WithRefreshPersistenceBatchInfo(baseCtx, RefreshPersistenceBatchInfo{})
	reservation := refreshPersistenceReservationFromContext(ctx)
	reservationOwned := false
	defer func() {
		if reservationOwned {
			reservation.release()
		}
	}()
	attemptTimeout := m.refreshCommitAttemptTimeout
	if attemptTimeout <= 0 {
		attemptTimeout = refreshCommitTimeout
	}
	maxAttempts := m.refreshCommitMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = refreshCommitAttempts
	}
	for {
		currentCoordinator := m.refreshPersistence.Load()
		if reservation == nil || reservation.coordinator != currentCoordinator {
			if reservationOwned {
				reservation.release()
				reservationOwned = false
			}
			acquired, errReserve := currentCoordinator.acquireContext(baseCtx, priority, expected.ID)
			if errReserve != nil {
				if m.refreshPersistence.Load() != currentCoordinator {
					reservation = nil
					continue
				}
				var authErr *Error
				if errors.As(errReserve, &authErr) && authErr != nil && authErr.Code == "refresh_persist_backpressure" {
					m.markChatGPTWebRefreshBackpressure(expected, pendingUntil, authErr)
				}
				return nil, errReserve
			}
			reservation = acquired
			reservationOwned = true
		}

		commitBaseCtx := reservation.context(baseCtx)
		commitBaseCtx = withRefreshPersistenceCoordinatorExpectation(commitBaseCtx, currentCoordinator)
		if m.refreshPersistence.Load() != currentCoordinator {
			continue
		}

		var lastErr error
		storeChanged := false
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			commitCtx, cancelCommit := context.WithTimeout(context.WithoutCancel(commitBaseCtx), attemptTimeout)
			saved, errCommit := commit(commitCtx)
			cancelCommit()
			if errCommit == nil {
				return saved, nil
			}
			if errors.Is(errCommit, errRefreshPersistenceStoreChanged) {
				storeChanged = true
				break
			}
			lastErr = errCommit
			if errors.Is(errCommit, ErrRefreshPersistenceSuperseded) {
				return nil, ErrAuthMutationIdentityChanged
			}
			if errors.Is(errCommit, ErrAuthMutationIdentityChanged) {
				return nil, errCommit
			}
			if outcome, explicit := SaveOutcomeFromError(errCommit); explicit && outcome == SaveOutcomeRolledBack {
				failure := newChatGPTWebRefreshCommitFailure(updated)
				if m.markChatGPTWebRefreshCommitFailure(expected, updated, pendingUntil, failure) {
					m.logChatGPTWebRefreshCommitFailure(ctx, expected.ID, errCommit)
					return nil, failure
				}
				return nil, errCommit
			}
			if attempt < maxAttempts && m.refreshCommitRetryObserved != nil {
				m.refreshCommitRetryObserved(expected.ID, attempt)
			}
		}
		if storeChanged {
			if m.refreshPersistence.Load() == currentCoordinator {
				return nil, errRefreshPersistenceStoreChanged
			}
			continue
		}
		failure := newChatGPTWebRefreshCommitFailure(updated)
		m.markChatGPTWebRefreshCommitFailure(expected, updated, pendingUntil, failure)
		m.logChatGPTWebRefreshCommitFailure(ctx, expected.ID, lastErr)
		return nil, failure
	}
}

func (m *Manager) markChatGPTWebRefreshBackpressure(expected *Auth, pendingUntil time.Time, failure *Error) {
	if m == nil || expected == nil || failure == nil {
		return
	}
	now := time.Now()
	var snapshot *Auth
	m.mu.Lock()
	current := m.credentials.get(expected.ID)
	if runtimeMetadataMutationMatchesCurrent(current, expected) {
		current.LastError = failure
		current.NextRefreshAfter = now.Add(refreshFailureBackoff)
		current.UpdatedAt = now
		clearRefreshPendingMarker(current, pendingUntil)
		m.installAuthLocked(current.ID, current)
		snapshot = current.Clone()
		if m.scheduler != nil {
			m.scheduler.upsertAuthState(snapshot)
		}
	}
	m.mu.Unlock()
	if snapshot != nil {
		m.queueRefreshReschedule(snapshot.ID)
		m.Hook().OnAuthUpdated(context.Background(), snapshot.Clone())
	}
}

func newChatGPTWebRefreshCommitFailure(updated *Auth) *Error {
	retryable := chatGPTWebRefreshCommitCanRetry(updated)
	return &Error{
		Code:       "refresh_persist_failed",
		Message:    "refreshed credential could not be persisted",
		Retryable:  retryable,
		HTTPStatus: http.StatusServiceUnavailable,
	}
}

func chatGPTWebRefreshCommitCanRetry(auth *Auth) bool {
	if auth == nil {
		return false
	}
	credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential != nil || credential == nil {
		return false
	}
	return credential.RefreshStrategy == chatgptwebauth.RefreshStrategyChatGPTSession ||
		credential.RefreshStrategy == chatgptwebauth.RefreshStrategyCodexSource
}

func (m *Manager) markChatGPTWebRefreshCommitFailure(expected, updated *Auth, pendingUntil time.Time, failure *Error) bool {
	if m == nil || expected == nil || failure == nil {
		return false
	}
	now := time.Now()
	var snapshot *Auth
	reschedule := false
	m.mu.Lock()
	current := m.credentials.get(expected.ID)
	if runtimeMetadataMutationMatchesCurrent(current, expected) {
		if chatGPTWebRefreshCommitCanRetry(updated) {
			current.LastError = failure
			current.NextRefreshAfter = now.Add(refreshFailureBackoff)
			current.UpdatedAt = now
			clearRefreshPendingMarker(current, pendingUntil)
			reschedule = true
		} else {
			if current.Metadata == nil {
				current.Metadata = make(map[string]any)
			}
			current.Metadata["lifecycle_state"] = LifecycleStateReauthRequired
			current.Metadata["lifecycle_reason"] = failure.Code
			current.Metadata["lifecycle_updated_at"] = now.UTC().Format(time.RFC3339)
			current.LastError = failure
			current.NextRefreshAfter = time.Time{}
			current.UpdatedAt = now
			clearRefreshPendingMarker(current, pendingUntil)
			applyLifecycleRuntimeState(current)
		}
		m.credentials.updateManagementAuthCatalogLocked(current)
		snapshot = current.Clone()
	}
	m.mu.Unlock()
	if snapshot != nil && m.scheduler != nil {
		m.scheduler.upsertAuthState(snapshot)
	}
	if reschedule {
		m.queueRefreshReschedule(expected.ID)
	}
	return snapshot != nil
}

func (m *Manager) logChatGPTWebRefreshCommitFailure(ctx context.Context, authID string, err error) {
	logEntryWithRequestID(ctx).
		WithField("auth_id", authID).
		WithError(err).
		Error("failed to persist refreshed ChatGPT Web credential")
}

func (m *Manager) deferRefreshAfterProxyFailure(id string, expected *Auth, pendingUntil time.Time, err error) {
	if m == nil || strings.TrimSpace(id) == "" {
		return
	}
	delay := refreshFailureBackoff
	if retryAfter := retryAfterFromError(err); retryAfter != nil && *retryAfter > 0 {
		delay = *retryAfter
	}
	next := time.Now().Add(delay)
	shouldReschedule := false
	m.mu.Lock()
	if current := m.credentials.get(id); runtimeMetadataMutationMatchesCurrent(current, expected) {
		current.NextRefreshAfter = next
		shouldReschedule = true
	} else if expected != nil {
		shouldReschedule = clearRefreshPendingMarker(current, pendingUntil)
	}
	m.mu.Unlock()
	if shouldReschedule {
		m.queueRefreshReschedule(id)
	}
}

func (m *Manager) applyRefreshedAuth(ctx context.Context, expected, refreshBaseline, updated *Auth, pendingUntil time.Time) (*Auth, error) {
	if m == nil || expected == nil || updated == nil || expected.ID == "" {
		return nil, nil
	}
	id := expected.ID
	updated.ID = id
	clearRuntimeProxy(updated)
	if IsRetiredGeminiCLIAuth(updated) {
		result, errRetired := m.handleRetiredAuth(ctx, updated, expected)
		if result == nil {
			m.mu.Lock()
			clearedPending := false
			if current := m.credentials.get(id); !runtimeMetadataMutationMatchesCurrent(current, expected) {
				clearedPending = clearRefreshPendingMarker(current, pendingUntil)
			}
			m.mu.Unlock()
			if clearedPending {
				m.queueRefreshReschedule(id)
			}
		}
		return result, errRetired
	}
	refreshOutput := updated.Clone()
	refreshIdentityChanged := ChatGPTWebCredentialRefreshIdentityChanged(refreshBaseline, refreshOutput)
	requestUnauthorized, _ := ctx.Value(chatGPTWebUnauthorizedRefreshContextKey{}).(bool)
	requestUnauthorized = requestUnauthorized && refreshBaseline != nil && refreshBaseline.LastError != nil &&
		(refreshBaseline.LastError.StatusCode() == http.StatusUnauthorized || strings.EqualFold(refreshBaseline.LastError.Code, "unauthorized"))
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, id)
	if errLock != nil {
		return nil, errLock
	}

	m.mu.Lock()
	current := m.credentials.get(id)
	if !runtimeMetadataMutationMatchesCurrent(current, expected) || !m.codexRefreshCurrentLocked(ctx, current, refreshBaseline) {
		clearedPending := clearRefreshPendingMarker(current, pendingUntil)
		m.mu.Unlock()
		unlockPersist()
		if clearedPending {
			m.queueRefreshReschedule(id)
		}
		return nil, nil
	}
	if !updated.indexAssigned && updated.Index == "" {
		updated.Index = current.Index
		updated.indexAssigned = current.indexAssigned
	}
	updated.EnsureIndex()
	if !refreshIdentityChanged {
		carryForwardConcurrentRefreshMetadata(refreshBaseline, current, refreshOutput, updated)
	}
	carryForwardCodexAdminSettings(current, updated)
	carryForwardConfiguredAuthWeight(current, updated)
	carryForwardConfiguredRequestScopedErrors(current, updated)
	carryCredentialAliases(current, updated)
	credentialChanged := prepareRefreshedChatGPTWebCredentialReplacement(current, updated, time.Now())
	if !credentialChanged {
		carryForwardConcurrentRefreshRuntimeState(refreshBaseline, current, updated)
	}
	clearUnauthorizedRefreshState(updated, time.Now(), requestUnauthorized)
	expectedSourceHash := authSourceHash(current)
	m.mu.Unlock()

	persistCtx := ctx
	if expectedSourceHash != "" && m.SupportsSourceConditionalSave() {
		persistCtx = WithSourceHashSavePrecondition(persistCtx, expectedSourceHash)
	}
	if errPersist := m.persistWithoutLock(persistCtx, updated, false); errPersist != nil {
		unlockPersist()
		return nil, errPersist
	}

	m.mu.Lock()
	current = m.credentials.get(id)
	if !runtimeMetadataMutationMatchesCurrent(current, expected) || !m.codexRefreshCurrentLocked(ctx, current, refreshBaseline) {
		clearedPending := clearRefreshPendingMarker(current, pendingUntil)
		m.mu.Unlock()
		unlockPersist()
		if clearedPending {
			m.queueRefreshReschedule(id)
		}
		return nil, nil
	}
	if !refreshIdentityChanged {
		carryForwardConcurrentRefreshMetadata(refreshBaseline, current, refreshOutput, updated)
	}
	carryForwardCodexAdminSettings(current, updated)
	carryForwardConfiguredAuthWeight(current, updated)
	carryForwardConfiguredRequestScopedErrors(current, updated)
	carryCredentialAliases(current, updated)
	credentialChanged = prepareRefreshedChatGPTWebCredentialReplacement(current, updated, time.Now())
	if !credentialChanged {
		carryForwardConcurrentRefreshRuntimeState(refreshBaseline, current, updated)
	}
	modelsToResume := clearUnauthorizedRefreshState(updated, time.Now(), requestUnauthorized)
	updated.EnsureIndex()
	preserveRuntimeInstance := isNativeChatGPTWebCredentialAuth(updated) && !credentialChanged
	var replaced *Auth
	if !preserveRuntimeInstance {
		m.beginAuthInstanceCleanupLocked(id)
		replaced = current.Clone()
	}
	updatedClone := updated.Clone()
	updatedClone.installationID = uuid.NewString()
	if preserveRuntimeInstance {
		updatedClone.instanceID = current.instanceID
		updatedClone.instanceState = current.instanceState
	} else {
		updatedClone.instanceID = uuid.NewString()
		updatedClone.instanceState = &authInstanceState{imageCatalog: m.models}
		updatedClone.bindExecutorOwner(m.executors[executorKeyFromAuth(updatedClone)])
	}
	if credentialChanged {
		updatedClone.requestRefreshFamilyID = uuid.NewString()
	} else {
		updatedClone.requestRefreshFamilyID = expected.requestRefreshFamilyID
		if updatedClone.requestRefreshFamilyID == "" {
			updatedClone.requestRefreshFamilyID = uuid.NewString()
		}
	}
	m.installAuthLocked(id, updatedClone)
	confirmCodexRenewal(ctx, refreshBaseline, updatedClone)
	if strings.EqualFold(strings.TrimSpace(updatedClone.Provider), "chatgpt-web") {
		if lockValue, ok := m.requestRefreshLocks.Load(id); ok {
			if requestLock, _ := lockValue.(*authRequestRefreshLock); requestLock != nil {
				requestLock.remember(updatedClone.Provider, expected, updatedClone)
			}
		}
	}
	m.mu.Unlock()

	m.syncCooldownStatus(id)
	if isAPIKeyAuth(current) || isAPIKeyAuth(updatedClone) {
		m.rebuildAPIKeyModelAliasFromRuntimeConfig()
	}
	if m.scheduler != nil {
		m.scheduler.upsertAuth(updatedClone)
	}
	for _, model := range modelsToResume {
		m.modelStatus.ResumeClientModel(id, model)
	}
	result := updatedClone.Clone()
	unlockPersist()
	hookCtx := withoutChatGPTWebCredentialUpdateMarkers(ctx)
	if credentialChanged {
		hookCtx = withChatGPTWebCredentialReplacement(hookCtx)
	} else if isNativeChatGPTWebCredentialAuth(updatedClone) {
		hookCtx = withChatGPTWebCredentialRefresh(hookCtx)
	}
	notifyUpdated := func() {
		if !m.authInstallationCurrent(updatedClone) {
			return
		}
		m.Hook().OnAuthUpdated(hookCtx, result.Clone())
	}
	if replaced != nil {
		m.finishAuthSessionCleanup(id, replaced, "auth_refreshed", notifyUpdated)
	} else {
		notifyUpdated()
	}
	return result, nil
}
