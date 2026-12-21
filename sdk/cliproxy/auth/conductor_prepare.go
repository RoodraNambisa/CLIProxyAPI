package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type requestAuthPersistenceError struct {
	err error
}

func (e requestAuthPersistenceError) Error() string      { return e.err.Error() }
func (e requestAuthPersistenceError) Unwrap() error      { return e.err }
func (requestAuthPersistenceError) SkipAuthResult() bool { return true }

// IsRequestAuthPersistenceError distinguishes local credential commits from
// provider authentication failures without exposing the underlying store error.
func IsRequestAuthPersistenceError(err error) bool {
	var target requestAuthPersistenceError
	return errors.As(err, &target)
}

func (m *Manager) prepareRequestAuth(ctx context.Context, executor ProviderExecutor, auth *Auth, options ...cliproxyexecutor.Options) (*Auth, error) {
	if m == nil || executor == nil || auth == nil {
		return auth, nil
	}
	preparer, ok := executor.(RequestAuthPreparer)
	if len(options) > 0 {
		if prepared, exists := cliproxyexecutor.ProviderPreparedRequest(options[0], executor.Identifier()); exists {
			if scoped, scopedOK := prepared.(RequestAuthPreparer); scopedOK {
				preparer, ok = scoped, true
			}
		}
	}
	if !ok || !preparer.ShouldPrepareRequestAuth(auth) {
		return auth, nil
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	if provider != "chatgpt-web" && provider != "codex" && provider != "meta" || strings.TrimSpace(auth.ID) == "" {
		return m.prepareRequestAuthSynchronized(ctx, executor, preparer, auth)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return auth, err
	}
	flightKey := requestAuthPrepareFlightKey(auth)
	if scoped, ok := preparer.(interface{ RequestAuthPreparationScope() string }); ok {
		flightKey += "\x00" + scoped.RequestAuthPreparationScope()
	}
	resultChannel := m.refresh.prepare.DoChan(flightKey, func() (any, error) {
		workerCtx := context.WithoutCancel(ctx)
		if provider == "chatgpt-web" {
			releaseFlight, errFlight := m.beginRequestRefreshFlight()
			if errFlight != nil {
				return nil, errFlight
			}
			defer releaseFlight()
			var cancelWorker context.CancelFunc
			workerCtx, cancelWorker = context.WithTimeout(workerCtx, chatGPTWebRefreshFlightTimeout)
			defer cancelWorker()
			reservation, errReserve := m.refresh.persistence.Load().acquireContext(
				workerCtx,
				RefreshPersistencePrioritySession,
				auth.ID,
			)
			if errReserve != nil {
				return nil, requestAuthPersistenceError{err: errReserve}
			}
			defer reservation.release()
			workerCtx = reservation.context(workerCtx)
		}
		return m.prepareRequestAuthSynchronized(workerCtx, executor, preparer, auth)
	})
	select {
	case <-ctx.Done():
		return auth, ctx.Err()
	case result := <-resultChannel:
		if result.Err != nil {
			return auth, result.Err
		}
		prepared, ok := result.Val.(*Auth)
		if !ok && result.Val != nil {
			return auth, fmt.Errorf("chatgpt-web request auth preparation returned %T", result.Val)
		}
		return prepared, nil
	}
}

func requestAuthPrepareFlightKey(auth *Auth) string {
	if auth == nil {
		return ""
	}
	key := strings.ToLower(strings.TrimSpace(auth.Provider)) + "\x00" + strings.TrimSpace(auth.ID)
	if auth.installationID != "" || auth.RuntimeInstanceID() != "" {
		key += "\x00" + auth.installationID + "\x00" + auth.RuntimeInstanceID()
	}
	if sourceHash := authSourceHash(auth); sourceHash != "" {
		key += "\x00" + sourceHash
	}
	return key
}

func (m *Manager) prepareRequestAuthSynchronized(ctx context.Context, executor ProviderExecutor, preparer RequestAuthPreparer, auth *Auth) (*Auth, error) {
	id := strings.TrimSpace(auth.ID)
	if id == "" {
		return preparer.PrepareRequestAuth(ctx, auth.Clone())
	}
	lockIDs := authRequestRefreshLockIDs(auth, id)
	lockedCtx, releaseLocks, errLock := m.refresh.keys.lock(ctx, lockIDs)
	if errLock != nil {
		return auth, errLock
	}
	defer releaseLocks()
	ctx = lockedCtx

	m.mu.RLock()
	current := m.credentials.get(id)
	if !requestPreparationMatchesCurrent(current, auth) {
		if agentIdentityTaskAlreadyAdvanced(current, auth) || metaMintAlreadyInstalled(current, auth) {
			target := current.Clone()
			m.mu.RUnlock()
			carryRuntimeProxy(auth, target)
			return target, nil
		}
		m.mu.RUnlock()
		return auth, runtimeAuthInstanceRetiredError()
	}
	target := current.Clone()
	m.mu.RUnlock()
	carryRuntimeProxy(auth, target)
	if !preparer.ShouldPrepareRequestAuth(target) {
		return target, nil
	}

	target.bindExecutorOwner(executor)
	prepareCtx, releasePreparation, active := target.BeginRuntimeExecution(ctx)
	if !active {
		return auth, runtimeAuthInstanceRetiredError()
	}
	updated, errPrepare := preparer.PrepareRequestAuth(prepareCtx, target.Clone())
	retiredDuringPreparation := releasePreparation()
	if retiredDuringPreparation || runtimeAuthInstanceRetiredContext(prepareCtx) {
		return auth, runtimeAuthInstanceRetiredError()
	}
	if errPrepare != nil && (updated == nil || !persistAuthUpdateForError(errPrepare)) {
		return auth, errPrepare
	}
	if updated == nil {
		return target, nil
	}
	refreshAware := isNativeChatGPTWebCredentialAuth(target) && isNativeChatGPTWebCredentialAuth(updated)
	installed, errUpdate := m.installPreparedRequestAuthDurably(ctx, target, updated, refreshAware)
	if errUpdate != nil {
		return updated, errUpdate
	}
	if errPrepare != nil {
		if installed != nil {
			return installed, errPrepare
		}
		return updated, errPrepare
	}
	if installed != nil {
		return installed, nil
	}
	return updated, nil
}

func (m *Manager) installPreparedRequestAuthDurably(ctx context.Context, expected, updated *Auth, refreshAware bool) (*Auth, error) {
	// Codex has its own grant journal. A local write failure must not apply
	// the ChatGPT Web re-login policy to a still-usable Codex access token.
	if !refreshAware || expected != nil && strings.EqualFold(expected.Provider, "codex") {
		return m.installPreparedRequestAuth(ctx, expected, updated, refreshAware)
	}
	return m.commitChatGPTWebRefreshDurably(ctx, expected, updated, time.Time{}, func(commitCtx context.Context) (*Auth, error) {
		return m.installPreparedRequestAuth(commitCtx, expected, updated, true)
	})
}

func (m *Manager) installPreparedRequestAuth(ctx context.Context, expected, updated *Auth, refreshAware bool) (*Auth, error) {
	return m.installPreparedRequestAuthWithRuntimeMetadata(ctx, expected, updated, refreshAware, false, false)
}

func (m *Manager) installPreparedRequestAuthWithRuntimeMetadata(
	ctx context.Context,
	expected, updated *Auth,
	refreshAware bool,
	allowRuntimeMetadataChanges bool,
	applyUpdatedLastError bool,
) (*Auth, error) {
	if m == nil || expected == nil || updated == nil || strings.TrimSpace(expected.ID) == "" {
		return updated, nil
	}
	id := expected.ID
	updated.ID = id
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, id, updated, false)
	if errDependency != nil {
		return nil, errDependency
	}
	ctx = lockedDependencyCtx
	var unlockDependencyOnce sync.Once
	releaseDependency := func() { unlockDependencyOnce.Do(unlockDependency) }
	defer releaseDependency()
	forceRuntimeReplacement := shouldForceRuntimeReplacement(ctx)
	skipRuntimeStateCarryForward := shouldSkipStateCarryForward(ctx)
	lockedCtx, unlockPersist, errLock := m.lockAuthMutationContext(ctx, updated)
	if errLock != nil {
		return nil, errLock
	}
	ctx = lockedCtx
	var unlockOnce sync.Once
	releasePersist := func() { unlockOnce.Do(unlockPersist) }
	defer releasePersist()

	m.mu.Lock()
	current := m.credentials.get(id)
	if !preparedRequestAuthMatchesCurrent(current, expected, allowRuntimeMetadataChanges) || !m.codexRefreshCurrentLocked(ctx, current, expected) {
		m.mu.Unlock()
		return nil, runtimeAuthInstanceRetiredError()
	}
	candidate := updated.Clone()
	if allowRuntimeMetadataChanges || strings.EqualFold(strings.TrimSpace(current.Provider), "codex") {
		carryForwardConcurrentRefreshMetadata(expected, current, updated, candidate)
	}
	if refreshAware {
		carryForwardCodexAdminSettings(current, candidate)
	}
	if refreshAware || authWeightConfigurationChanged(expected, current) {
		carryForwardConfiguredAuthWeight(current, candidate)
	}
	if refreshAware || requestScopedErrorConfigurationChanged(expected, current) {
		carryForwardConfiguredRequestScopedErrors(current, candidate)
	}
	if refreshAware || expected.Attributes[credentialAliasesKey] != current.Attributes[credentialAliasesKey] {
		carryCredentialAliases(current, candidate)
	}
	clearRuntimeProxy(candidate)
	if chatGPTWebEmailChanged(current, candidate) && m.shouldPersistAuth(ctx, candidate) {
		m.mu.Unlock()
		return nil, ErrChatGPTWebEmailImmutable
	}
	candidate.requestRefreshFamilyID = current.requestRefreshFamilyID
	if candidate.requestRefreshFamilyID == "" {
		candidate.requestRefreshFamilyID = uuid.NewString()
	}
	// Carry concurrent quota and cooldown changes across both commit checks.
	// A new Codex login starts its own refresh clock, without attesting renewal.
	var stamp time.Time
	if refreshAware {
		stamp, _ = ctx.Value(operatorRefreshTimeKey{}).(time.Time)
	} else if forceRuntimeReplacement && IsCodexOAuthCredential(updated) &&
		updated.CodexRefreshGrant() != "" && updated.CodexRefreshGrant() != expected.CodexRefreshGrant() {
		stamp = updated.LastRefreshedAt
	}
	carryRuntimeState := func(latest *Auth) {
		carryForwardPreparedAuthRuntimeState(latest, candidate)
		if !stamp.IsZero() {
			candidate.LastRefreshedAt = stamp
			candidate.NextRefreshAfter = time.Time{}
			candidate.UpdatedAt = stamp
		}
	}
	credentialChanged := preparePreparedRequestCredentialReplacement(current, candidate, time.Now(), refreshAware)
	if !credentialChanged && !skipRuntimeStateCarryForward {
		carryRuntimeState(current)
	}
	if applyUpdatedLastError {
		candidate.LastError = cloneError(updated.LastError)
	}
	normalizeChatGPTWebDependencyState(candidate)
	if chatGPTWebRegistrationEmail(candidate) != "" && m.credentials.chatGPTWebCredentialConflictLocked(id, candidate) {
		m.mu.Unlock()
		return nil, ErrChatGPTWebEmailAlreadyExists
	}
	candidate.EnsureIndex()
	expectedSourceHash := authSourceHash(current)
	m.mu.Unlock()

	persistCtx := ctx
	if expectedSourceHash != "" && m.SupportsSourceConditionalSave() {
		persistCtx = WithSourceHashSavePrecondition(persistCtx, expectedSourceHash)
	}
	if refreshAware {
		persistCtx = context.WithValue(persistCtx, trustedFillRefreshKey{}, true)
	}
	saved, errPersist := m.writeCredentialStore(persistCtx, candidate, false)
	if errPersist != nil {
		return nil, requestAuthPersistenceError{err: errPersist}
	}

	m.mu.Lock()
	if saved {
		m.credentials.savedLocked(id, candidate)
	}
	current = m.credentials.get(id)
	if !preparedRequestAuthMatchesCurrent(current, expected, allowRuntimeMetadataChanges) || !m.codexRefreshCurrentLocked(ctx, current, expected) {
		m.mu.Unlock()
		return nil, runtimeAuthInstanceRetiredError()
	}
	credentialChanged = preparePreparedRequestCredentialReplacement(current, candidate, time.Now(), refreshAware)
	if !credentialChanged && !skipRuntimeStateCarryForward {
		carryRuntimeState(current)
	}
	if applyUpdatedLastError {
		candidate.LastError = cloneError(updated.LastError)
	}
	normalizeChatGPTWebDependencyState(candidate)
	candidate.installationID = uuid.NewString()
	var replaced *Auth
	if credentialChanged || forceRuntimeReplacement {
		m.beginAuthInstanceCleanupLocked(id)
		replaced = current.Clone()
		candidate.instanceID = uuid.NewString()
		candidate.instanceState = m.newCredentialInstanceLocked(candidate)
		candidate.requestRefreshFamilyID = uuid.NewString()
	} else {
		candidate.instanceID = current.instanceID
		candidate.instanceState = current.instanceState
	}
	installedAuth := candidate.Clone()
	m.installAuthLocked(id, installedAuth)
	if _, completed := ctx.Value(operatorRefreshTimeKey{}).(time.Time); refreshAware && completed {
		confirmCodexRenewal(ctx, current, installedAuth)
	}
	installed := installedAuth.Clone()
	cleanupPending := m.credentials.selectionBlockedLocked(id)
	m.mu.Unlock()
	m.syncCooldownStatus(id)

	if m.scheduler != nil {
		m.scheduler.upsertAuth(installed.Clone())
	}
	if !cleanupPending {
		m.queueRefreshReschedule(id)
	}
	carryRuntimeProxy(expected, installed)
	releasePersist()
	releaseDependency()
	if replaced != nil {
		hookCtx := context.Background()
		if ctx != nil {
			hookCtx = context.WithoutCancel(ctx)
		}
		hookCtx = withoutChatGPTWebCredentialUpdateMarkers(hookCtx)
		cleanupReason := "auth_runtime_replaced"
		if credentialChanged {
			hookCtx = withChatGPTWebCredentialReplacement(hookCtx)
			cleanupReason = "auth_identity_changed"
		}
		hookAuth := installed.Clone()
		go m.finishAuthSessionCleanup(id, replaced, cleanupReason, func() {
			if m.readCredentials().authInstallationCurrent(installedAuth) {
				m.Hook().OnAuthUpdated(hookCtx, hookAuth.Clone())
			}
		})
	} else if m.readCredentials().authInstallationCurrent(installedAuth) {
		m.Hook().OnAuthUpdated(withoutChatGPTWebCredentialUpdateMarkers(ctx), installed.Clone())
	}
	return installed, nil
}

func (m *Manager) finishConditionalUpdate(installed *Auth, err error) (*Auth, bool, error) {
	if isRuntimeAuthInstanceRetiredError(err) {
		return nil, false, nil
	}
	if err != nil || installed == nil {
		return nil, false, err
	}
	m.NotifyRegionConsumer(installed.ID)
	return installed, true, nil
}

// UpdateIfCurrent persists updated only when expected still identifies the
// currently installed auth instance and source generation. It is intended for
// asynchronous provider work that must not overwrite a concurrent file reload
// or management edit.
func (m *Manager) UpdateIfCurrent(ctx context.Context, expected, updated *Auth) (*Auth, bool, error) {
	if m == nil || expected == nil || updated == nil || strings.TrimSpace(expected.ID) == "" {
		return nil, false, nil
	}
	installed, err := m.installPreparedRequestAuth(ctx, expected, updated, false)
	return m.finishConditionalUpdate(installed, err)
}

// UpdateChatGPTWebReloginIfCurrent installs a re-login result while allowing
// runtime-only metadata, such as rotated session cookies, Passkey counters, or
// image quota, to advance on the same installed credential. Management edits
// and credential replacements still supersede the re-login.
func (m *Manager) UpdateChatGPTWebReloginIfCurrent(ctx context.Context, expected, updated *Auth) (*Auth, bool, error) {
	if m == nil || expected == nil || updated == nil || strings.TrimSpace(expected.ID) == "" {
		return nil, false, nil
	}
	installed, err := m.installPreparedRequestAuthWithRuntimeMetadata(
		WithForceRuntimeReplacement(ctx),
		expected,
		updated,
		false,
		true,
		true,
	)
	return m.finishConditionalUpdate(installed, err)
}

// UpdateRefreshedIfCurrent installs a controlled refresh result while treating
// opaque token rotation as the same credential when account evidence agrees.
func (m *Manager) UpdateRefreshedIfCurrent(ctx context.Context, expected, updated *Auth) (*Auth, bool, error) {
	if m == nil || expected == nil || updated == nil || strings.TrimSpace(expected.ID) == "" {
		return nil, false, nil
	}
	installed, err := m.installPreparedRequestAuthDurably(ctx, expected, updated, true)
	return m.finishConditionalUpdate(installed, err)
}

func preparePreparedRequestCredentialReplacement(existing, next *Auth, now time.Time, refreshAware bool) bool {
	if refreshAware {
		return prepareRefreshedChatGPTWebCredentialReplacement(existing, next, now)
	}
	return prepareChatGPTWebCredentialReplacement(existing, next, now)
}

func (m *Manager) prepareRequestAuthWithUnauthorizedRefresh(ctx context.Context, executor ProviderExecutor, auth *Auth, options ...cliproxyexecutor.Options) (*Auth, bool, error) {
	if err := cliproxyexecutor.ImageRequestBudgetFromContext(ctx).Select(auth.Provider); err != nil {
		return auth, false, err
	}
	prepared, errPrepare := m.prepareRequestAuth(ctx, executor, auth, options...)
	if errPrepare == nil {
		return prepared, false, nil
	}
	var video *codexVideoRoute
	if len(options) != 0 {
		video = videoRoute(options[0])
	}
	if video.stopped(ctx, errPrepare) {
		return prepared, false, errPrepare
	}
	refreshed, attemptedRefresh, errRefresh := m.tryRefreshAfterUnauthorized(ctx, executor, auth, errPrepare, false)
	if errRefresh != nil {
		return prepared, attemptedRefresh, errRefresh
	}
	if !attemptedRefresh {
		return prepared, false, errPrepare
	}
	if video != nil && !video.canExecute(m, refreshed, auth.ExecutionProvider(), executor) {
		return refreshed, true, invalidVideoRequest()
	}
	prepared, errPrepare = m.prepareRequestAuth(ctx, executor, refreshed, options...)
	return prepared, true, errPrepare
}
