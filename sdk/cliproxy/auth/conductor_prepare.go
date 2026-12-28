package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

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
		if result.Shared {
			prepared = requestFlightAuth(prepared, auth)
		}
		return prepared, nil
	}
}

// A flight publishes one credential snapshot, but proxy bindings are selected
// per request. Neither the leader nor a waiter may mutate the published value.
func requestFlightAuth(result, caller *Auth) *Auth {
	owned := result.Clone()
	if caller != nil {
		clearRuntimeProxy(owned)
		carryRuntimeProxy(caller, owned)
	}
	return owned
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
	// Only ChatGPT Web owns this persistence queue and re-login policy.
	// Other providers handle their own write failures and refresh receipts.
	if !refreshAware || !isNativeChatGPTWebCredentialAuth(expected) {
		return m.installPreparedRequestAuth(ctx, expected, updated, refreshAware)
	}
	return m.commitChatGPTWebRefreshDurably(ctx, expected, updated, time.Time{}, func(commitCtx context.Context) (*Auth, error) {
		return m.installPreparedRequestAuth(commitCtx, expected, updated, true)
	})
}

func (m *Manager) installPreparedRequestAuth(ctx context.Context, expected, updated *Auth, refreshAware bool) (*Auth, error) {
	kind := updatePrepared
	if refreshAware {
		kind = updateRenewal
	}
	return m.commitPrepared(ctx, expected, updated, kind)
}

func (m *Manager) commitPrepared(ctx context.Context, expected, updated *Auth, kind updateKind) (*Auth, error) {
	if m == nil || expected == nil || updated == nil || strings.TrimSpace(expected.ID) == "" {
		return updated, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	updated.ID = expected.ID
	update := preparedUpdate(ctx, kind, expected, updated)
	return m.commitUpdate(ctx, &update)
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
	installed, err := m.commitPrepared(WithForceRuntimeReplacement(ctx), expected, updated, updateRelogin)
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
