package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

const authRequestRefreshResultLimit = 32

type authRequestRefreshResult struct {
	provider                string
	sourceInstallationID    string
	sourceRuntimeInstanceID string
	resultInstallationID    string
	resultRuntimeInstanceID string
}

type authRequestRefreshLock struct {
	semaphore chan struct{}
	active    int

	mu          sync.Mutex
	results     map[string]authRequestRefreshResult
	resultOrder []string
	failures    map[string]error
	waiters     map[string]int
}

type authRequestRefreshLocksContextKey struct{}

type authRequestRefreshLocksContext struct {
	manager *Manager
	locks   map[string]*authRequestRefreshLock
}

func authRequestRefreshLockIDs(auth *Auth, fallbackID string) []string {
	unique := make(map[string]struct{}, 2)
	if id := strings.TrimSpace(fallbackID); id != "" {
		unique[id] = struct{}{}
	}
	if auth != nil {
		if id := strings.TrimSpace(auth.ID); id != "" {
			unique[id] = struct{}{}
		}
		if strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") &&
			strings.EqualFold(chatGPTWebIdentityMetadataString(auth.Metadata, "refresh_strategy"), "codex_source") {
			if sourceID := chatGPTWebIdentityMetadataString(auth.Metadata, "source_auth_id"); sourceID != "" {
				unique[sourceID] = struct{}{}
			}
		}
	}
	ordered := make([]string, 0, len(unique))
	for id := range unique {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	return ordered
}

func sameAuthRequestRefreshLockIDs(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

// tryRefreshAfterUnauthorized applies the provider-specific recovery policy
// after an unauthorized response.
func (m *Manager) tryRefreshAfterUnauthorized(ctx context.Context, executor ProviderExecutor, auth *Auth, execErr error, alreadyTried bool) (*Auth, bool, error) {
	if _, handled := requestScopedActionFromError(execErr); handled {
		return auth, false, nil
	}
	if cliproxyexecutor.SingleAttempt(ctx) || m == nil || auth == nil || alreadyTried || execErr == nil || isKnownRequestFault(execErr) {
		return auth, false, nil
	}
	if recoverer, ok := executor.(UnauthorizedAuthRecoverer); ok && recoverer.ShouldRecoverUnauthorized(auth, execErr) {
		recovered, errRecover := m.recoverUnauthorizedAuth(ctx, executor, recoverer, auth, execErr)
		if errRecover != nil {
			return auth, true, errRecover
		}
		resolved, errProxy := m.ResolveProxyAuth(ctx, recovered)
		if errProxy != nil {
			return auth, true, errProxy
		}
		return resolved, true, nil
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	if provider == "chatgpt-web" {
		if !isChatGPTWebAuthenticationRecoveryError(execErr) {
			return auth, false, nil
		}
		wrapped := m.wrapChatGPTWebUnauthorizedRequestError(ctx, auth, execErr)
		return auth, isNativeChatGPTWebCredentialAuth(auth) && auth.LifecycleRefreshable(), wrapped
	}
	if !isUnauthorizedError(execErr) {
		return auth, false, nil
	}
	switch provider {
	case "antigravity", "xai", "copilot", "meta":
		if provider == "xai" && isAPIKeyAuth(auth) {
			return auth, false, nil
		}
		if !authHasRefreshCredential(auth) {
			return auth, false, nil
		}
	default:
		return auth, false, nil
	}

	refreshed, errRefresh := m.refreshProviderForRequest(ctx, auth.ID, authAccessToken(auth), provider, auth)
	if errRefresh != nil {
		log.Debugf("%s credential refresh before fallback failed for %s: %v", provider, auth.ID, errRefresh)
		if provider == "chatgpt-web" && isChatGPTWebCredentialUnavailableError(errRefresh) && !persistAuthUpdateForError(errRefresh) {
			return auth, true, execErr
		}
		return auth, true, errRefresh
	}
	if refreshed == nil {
		errRefresh = fmt.Errorf("%s credential refresh returned no auth", provider)
		log.Debugf("%s credential refresh before fallback failed for %s: %v", provider, auth.ID, errRefresh)
		return auth, true, errRefresh
	}
	resolved, errProxy := m.ResolveProxyAuth(ctx, refreshed)
	if errProxy != nil {
		return auth, true, errProxy
	}
	return resolved, true, nil
}

func (m *Manager) recoverUnauthorizedAuth(ctx context.Context, executor ProviderExecutor, recoverer UnauthorizedAuthRecoverer, auth *Auth, execErr error) (*Auth, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return auth, err
	}
	key := requestAuthPrepareFlightKey(auth) + "\x00unauthorized"
	if taskID := authMetadataString(auth, "task_id"); taskID != "" {
		key += "\x00" + taskID
	}
	workerCtx := context.WithoutCancel(ctx)
	resultChannel := m.requestPrepareFlights.DoChan(key, func() (any, error) {
		return m.recoverUnauthorizedAuthSynchronized(workerCtx, executor, recoverer, auth, execErr)
	})
	select {
	case <-ctx.Done():
		return auth, ctx.Err()
	case result := <-resultChannel:
		if result.Err != nil {
			return auth, result.Err
		}
		recovered, ok := result.Val.(*Auth)
		if !ok && result.Val != nil {
			return auth, fmt.Errorf("unauthorized auth recovery returned %T", result.Val)
		}
		return recovered, nil
	}
}

func (m *Manager) recoverUnauthorizedAuthSynchronized(ctx context.Context, executor ProviderExecutor, recoverer UnauthorizedAuthRecoverer, auth *Auth, execErr error) (*Auth, error) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return recoverer.RecoverUnauthorized(ctx, auth)
	}
	lockedCtx, releaseLocks, errLock := m.lockCredentialRefreshesContext(ctx, authRequestRefreshLockIDs(auth, auth.ID))
	if errLock != nil {
		return auth, errLock
	}
	defer releaseLocks()
	ctx = lockedCtx

	m.mu.RLock()
	current := m.auths[auth.ID]
	if !requestPreparationMatchesCurrent(current, auth) {
		if agentIdentityTaskAlreadyAdvanced(current, auth) {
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
	if !recoverer.ShouldRecoverUnauthorized(target, execErr) {
		return target, nil
	}
	target.bindExecutorOwner(executor)
	recoveryCtx, releaseRecovery, active := target.BeginRuntimeExecution(ctx)
	if !active {
		return auth, runtimeAuthInstanceRetiredError()
	}
	updated, errRecover := recoverer.RecoverUnauthorized(recoveryCtx, target.Clone())
	retiredDuringRecovery := releaseRecovery()
	if retiredDuringRecovery || runtimeAuthInstanceRetiredContext(recoveryCtx) {
		return auth, runtimeAuthInstanceRetiredError()
	}
	if errRecover != nil {
		return auth, errRecover
	}
	if updated == nil {
		return target, nil
	}
	installed, errInstall := m.installPreparedRequestAuth(ctx, target, updated, false)
	if errInstall != nil {
		return updated, errInstall
	}
	if closer, ok := executor.(AuthExecutionSessionCloser); ok && installed != nil {
		closer.CloseAuthExecutionSessions(installed.ID, "agent_task_rotated")
	}
	if installed != nil {
		return installed, nil
	}
	return updated, nil
}

func (m *Manager) refreshAntigravityForRequest(ctx context.Context, id, failedAccessToken string) (*Auth, error) {
	return m.refreshProviderForRequest(ctx, id, failedAccessToken, "antigravity", nil)
}

func (m *Manager) beginRequestRefreshFlight() (func(), error) {
	if m == nil {
		return nil, errors.New("auth manager is nil")
	}
	m.executorLifecycleMu.Lock()
	defer m.executorLifecycleMu.Unlock()
	if m.executorsClosed || m.executorCloseSealed {
		return nil, errors.New("auth manager executors are closed")
	}
	m.refreshFlightWG.Add(1)
	return m.refreshFlightWG.Done, nil
}

func refreshExecutorCredential(ctx context.Context, executor ProviderExecutor, auth, baseline *Auth) (*Auth, error) {
	if isCodexRefreshSource(baseline) {
		// Clone leaves empty maps and nested SDK extensions shared.
		if len(auth.Metadata) == 0 {
			auth.Metadata = make(map[string]any)
		} else {
			for key, value := range auth.Metadata {
				auth.Metadata[key] = cloneCodexMetadataValue(value)
			}
		}
		detachCodexRefreshStorage(auth)
	}
	var updated *Auth
	var err error
	if durable, ok := executor.(DurableRefreshExecutor); ok {
		updated, err = durable.RefreshToCompletion(ctx, auth)
	} else {
		updated, err = executor.Refresh(ctx, auth)
	}
	if err != nil && isCodexRefreshSource(baseline) {
		// Failed plugins may have mutated the input before returning an error.
		return nil, err
	}
	return updated, err
}

func (m *Manager) refreshProviderForRequest(ctx context.Context, id, failedAccessToken, provider string, expected *Auth) (*Auth, error) {
	if m == nil {
		return nil, errors.New("auth manager is nil")
	}
	if !strings.EqualFold(strings.TrimSpace(provider), "chatgpt-web") {
		return m.refreshProviderForRequestSynchronized(ctx, id, failedAccessToken, provider, expected, nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return m.waitForChatGPTWebRequestRefresh(ctx, id, failedAccessToken, expected, true)
}

func (m *Manager) waitForChatGPTWebRequestRefresh(
	ctx context.Context,
	id string,
	failedAccessToken string,
	expected *Auth,
	validateUnauthorized bool,
) (*Auth, error) {
	flight, errStart := m.startChatGPTWebRequestRefreshFlight(ctx, id, failedAccessToken, expected, validateUnauthorized)
	if errStart != nil {
		return nil, errStart
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-flight.done:
		if flight.result.Err != nil {
			return nil, flight.result.Err
		}
		refreshed, ok := flight.result.Val.(*Auth)
		if !ok && flight.result.Val != nil {
			return nil, fmt.Errorf("chatgpt-web credential refresh returned %T", flight.result.Val)
		}
		return refreshed, nil
	}
}

func (m *Manager) startChatGPTWebRequestRefreshFlight(
	ctx context.Context,
	id string,
	failedAccessToken string,
	expected *Auth,
	validateUnauthorized bool,
) (*chatGPTWebRequestRefreshFlight, error) {
	if m == nil {
		return nil, errors.New("auth manager is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := chatGPTWebRequestRefreshFlightKey(id, expected)
	if validateUnauthorized {
		key += "\x00unauthorized"
		if revoked, _ := ctx.Value(chatGPTWebRevokedAccessTokenContextKey{}).(bool); revoked {
			key += "\x00revoked"
		}
	} else {
		key += "\x00maintenance"
	}
	m.chatGPTWebRefreshMu.Lock()
	if active := m.chatGPTWebRefreshes[key]; active != nil {
		if validateUnauthorized {
			m.chatGPTWebRequestRefreshMetrics.deduplicated.Add(1)
		}
		m.chatGPTWebRefreshMu.Unlock()
		return active, nil
	}
	releaseFlight, errFlight := m.beginRequestRefreshFlight()
	if errFlight != nil {
		m.chatGPTWebRefreshMu.Unlock()
		return nil, errFlight
	}
	if m.chatGPTWebRefreshes == nil {
		m.chatGPTWebRefreshes = make(map[string]*chatGPTWebRequestRefreshFlight)
	}
	flight := &chatGPTWebRequestRefreshFlight{done: make(chan struct{})}
	m.chatGPTWebRefreshes[key] = flight
	if validateUnauthorized {
		m.chatGPTWebRequestRefreshMetrics.queued.Add(1)
	}
	scheduler := m.scheduler
	if scheduler != nil {
		scheduler.blockAuthRequestRefresh(id)
	}
	m.chatGPTWebRefreshMu.Unlock()

	// Refresh tokens may rotate, so one shared worker per auth generation must
	// finish applying its result even when every initiating request stops waiting.
	go func() {
		defer releaseFlight()
		if validateUnauthorized {
			m.chatGPTWebRequestRefreshMetrics.queued.Add(-1)
			m.chatGPTWebRequestRefreshMetrics.running.Add(1)
			defer m.chatGPTWebRequestRefreshMetrics.running.Add(-1)
		}
		workerCtx, cancelWorker := context.WithTimeout(context.WithoutCancel(ctx), chatGPTWebRefreshFlightTimeout)
		defer cancelWorker()
		if validateUnauthorized {
			workerCtx = context.WithValue(workerCtx, chatGPTWebUnauthorizedRefreshContextKey{}, true)
		}
		refreshAttempted := false
		reservation, errReserve := m.refreshPersistence.Load().acquireContext(
			workerCtx,
			RefreshPersistencePrioritySession,
			id,
		)
		if errReserve != nil {
			flight.result.Err = errReserve
		} else {
			workerCtx = reservation.context(workerCtx)
			refreshAttempted = true
			flight.result.Val, flight.result.Err = m.refreshProviderForRequestSynchronized(workerCtx, id, failedAccessToken, "chatgpt-web", expected, nil)
			reservation.release()
		}
		if validateUnauthorized {
			if flight.result.Err == nil {
				m.chatGPTWebRequestRefreshMetrics.succeeded.Add(1)
			} else {
				m.chatGPTWebRequestRefreshMetrics.failed.Add(1)
				m.chatGPTWebRequestRefreshMetrics.observeOutcome(chatGPTWebRequestRefreshOutcome(flight.result.Err))
			}
			backpressured := (!refreshAttempted && chatGPTWebRequestRefreshBackpressured(errReserve)) ||
				chatGPTWebRequestRefreshPersistenceBackpressured(flight.result.Err)
			if backpressured {
				m.chatGPTWebRequestRefreshMetrics.backpressured.Add(1)
				m.markChatGPTWebUnauthorizedRefreshBackpressure(expected, failedAccessToken, flight.result.Err)
			} else if refreshAttempted && flight.result.Err != nil && !errors.Is(flight.result.Err, context.Canceled) {
				m.markChatGPTWebUnauthorizedRefreshFailure(expected, failedAccessToken)
			}
		}
		if validateUnauthorized {
			if recovered, ok := flight.result.Val.(*Auth); ok && recovered != nil {
				switch recovered.LifecycleState() {
				case LifecycleStateDead:
					m.chatGPTWebRequestRefreshMetrics.deadConfirmed.Add(1)
				case LifecycleStateReloginPending:
					m.mu.RLock()
					executor := m.executors["chatgpt-web"]
					m.mu.RUnlock()
					if trigger, okTrigger := executor.(backgroundReloginTrigger); okTrigger {
						trigger.TriggerBackgroundRelogin(recovered)
					}
				}
			}
		}

		m.chatGPTWebRefreshMu.Lock()
		if m.chatGPTWebRefreshes[key] == flight {
			delete(m.chatGPTWebRefreshes, key)
		}
		m.chatGPTWebRefreshMu.Unlock()
		if scheduler != nil {
			current, _ := m.GetByID(id)
			scheduler.unblockAuthRequestRefresh(id, current)
		}
		close(flight.done)
	}()
	return flight, nil
}

func chatGPTWebRequestRefreshBackpressured(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var authErr *Error
	return errors.As(err, &authErr) && authErr != nil && authErr.Code == "refresh_persist_backpressure"
}

func chatGPTWebRequestRefreshPersistenceBackpressured(err error) bool {
	if err == nil {
		return false
	}
	var authErr *Error
	return errors.As(err, &authErr) && authErr != nil && authErr.Code == "refresh_persist_backpressure"
}

func (m *Manager) markChatGPTWebUnauthorizedRefreshBackpressure(expected *Auth, failedAccessToken string, cause error) {
	if m == nil || expected == nil {
		return
	}
	now := time.Now()
	retryAt := now.Add(refreshPendingBackoff)
	failure := &Error{
		Code:       "refresh_persist_backpressure",
		Message:    "credential refresh is waiting for persistence capacity",
		Retryable:  true,
		HTTPStatus: http.StatusServiceUnavailable,
	}
	var authErr *Error
	if errors.As(cause, &authErr) && authErr != nil {
		failure = cloneError(authErr)
	}

	unblockResult := m.lockResultMutation(expected.ID)
	var snapshot *Auth
	m.mu.Lock()
	current := m.auths[expected.ID]
	if current != nil &&
		runtimeMetadataMutationMatchesCurrent(current, expected) &&
		current.LifecycleRefreshable() &&
		authAccessToken(current) == failedAccessToken {
		current.Status = StatusError
		current.StatusMessage = failure.Message
		current.LastError = failure
		current.Unavailable = true
		current.CooldownScope = cooldownScopeAuth
		current.fixedCooldown = false
		current.NextRetryAfter = retryAt
		current.NextRefreshAfter = retryAt
		current.UpdatedAt = now
		m.updateManagementAuthCatalogLocked(current)
		snapshot = current.Clone()
	}
	m.mu.Unlock()
	if snapshot != nil && m.resultPersistence != nil && m.SupportsSourceConditionalSave() {
		m.resultPersistence.enqueue(snapshot.ID)
	}
	unblockResult()
	if snapshot == nil {
		return
	}
	if m.scheduler != nil {
		m.scheduler.upsertAuthState(snapshot)
	}
	m.queueRefreshReschedule(snapshot.ID)
	m.Hook().OnAuthUpdated(context.Background(), snapshot.Clone())
}

func (m *Manager) markChatGPTWebUnauthorizedRefreshFailure(expected *Auth, failedAccessToken string) {
	if m == nil || expected == nil {
		return
	}
	m.mu.RLock()
	current := m.auths[expected.ID]
	if current == nil ||
		!runtimeMetadataMutationMatchesCurrent(current, expected) ||
		!current.LifecycleRefreshable() ||
		authAccessToken(current) != failedAccessToken {
		m.mu.RUnlock()
		return
	}
	snapshot := current.Clone()
	m.mu.RUnlock()

	result := resultForAuth(snapshot, "chatgpt-web", "", false)
	result.Error = &Error{
		Code:       "unauthorized",
		Message:    "credential refresh did not recover upstream authorization",
		HTTPStatus: http.StatusUnauthorized,
	}
	m.markExecutionResult(context.Background(), result)
}

func (m *Manager) markChatGPTWebTerminalLifecycle(expected *Auth, lifecycle *chatgptwebauth.AuthError) {
	if m == nil || expected == nil || lifecycle == nil || lifecycle.State != chatgptwebauth.LifecycleDead {
		return
	}
	reason := chatgptwebauth.SafeLifecycleReason(lifecycle.Code)
	if reason != "account_deleted" && reason != "account_deactivated" {
		return
	}
	now := time.Now()
	status := lifecycle.StatusCode
	if status == 0 {
		status = lifecycle.Status
	}
	if status == 0 {
		status = http.StatusForbidden
	}
	unlockResult := m.lockResultMutation(expected.ID)
	var snapshot *Auth
	m.mu.Lock()
	current := m.auths[expected.ID]
	if runtimeMetadataMutationMatchesCurrent(current, expected) && isNativeChatGPTWebCredentialAuth(current) {
		if current.Metadata == nil {
			current.Metadata = make(map[string]any)
		}
		current.Metadata["lifecycle_state"] = LifecycleStateDead
		current.Metadata["lifecycle_reason"] = reason
		current.Metadata["lifecycle_updated_at"] = now.UTC().Format(time.RFC3339)
		chatgptwebauth.RecordLifecycleFailure(current.Metadata, lifecycle)
		current.LastError = &Error{
			Code:       reason,
			Message:    "upstream confirmed that the account is unavailable",
			HTTPStatus: status,
		}
		current.NextRetryAfter = time.Time{}
		current.NextRefreshAfter = time.Time{}
		current.UpdatedAt = now
		applyLifecycleRuntimeState(current)
		m.updateManagementAuthCatalogLocked(current)
		snapshot = current.Clone()
	}
	m.mu.Unlock()
	if snapshot != nil && m.resultPersistence != nil && authSourceHash(snapshot) != "" && m.SupportsSourceConditionalSave() {
		m.resultPersistence.enqueue(snapshot.ID)
	}
	unlockResult()
	if snapshot == nil {
		return
	}
	if m.scheduler != nil {
		m.scheduler.upsertAuthState(snapshot)
	}
	m.Hook().OnAuthUpdated(context.Background(), snapshot.Clone())
}

func chatGPTWebRequestRefreshFlightKey(id string, expected *Auth) string {
	key := strings.TrimSpace(id)
	if sourceKey := authRequestRefreshSourceKey("chatgpt-web", expected); sourceKey != "" {
		key += "\x00" + sourceKey
	}
	return key
}

func (m *Manager) refreshProviderForRequestSynchronized(ctx context.Context, id, failedAccessToken, provider string, expected *Auth, validate func(*Auth) error) (*Auth, error) {
	if m == nil {
		return nil, errors.New("auth manager is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, errors.New("auth id is empty")
	}
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" {
		return nil, errors.New("auth provider is empty")
	}
	requestUnauthorized, _ := ctx.Value(chatGPTWebUnauthorizedRefreshContextKey{}).(bool)

	lockIDs := []string{id}
	if provider == "chatgpt-web" {
		lockSource := expected
		if lockSource == nil {
			m.mu.RLock()
			lockSource = m.auths[id]
			m.mu.RUnlock()
		}
		lockIDs = authRequestRefreshLockIDs(lockSource, id)
	}
	lock, alreadyHeld := authRequestRefreshLockFromContext(ctx, m, id)
	if !alreadyHeld {
		lockedCtx, releaseLocks, errLock := m.lockCredentialRefreshesContext(ctx, lockIDs)
		if errLock != nil {
			return nil, errLock
		}
		defer releaseLocks()
		ctx = lockedCtx
		lock, alreadyHeld = authRequestRefreshLockFromContext(ctx, m, id)
	}
	if !alreadyHeld || lock == nil || lock.semaphore == nil {
		return nil, errors.New("invalid auth refresh lock")
	}
	for _, lockID := range lockIDs {
		if _, held := authRequestRefreshLockFromContext(ctx, m, lockID); !held {
			return nil, errors.New("incomplete auth refresh lock set")
		}
	}
	releaseResultWaiter := lock.track(provider, expected)
	defer releaseResultWaiter()

	m.mu.Lock()
	auth := m.auths[id]
	if auth == nil || m.authExecutionBlockedLocked(ctx, auth) || !strings.EqualFold(strings.TrimSpace(auth.Provider), provider) {
		m.mu.Unlock()
		return nil, fmt.Errorf("%s auth not available", provider)
	}
	if validate != nil {
		if errValidate := validate(auth); errValidate != nil {
			m.mu.Unlock()
			return nil, errValidate
		}
	}
	if provider == "chatgpt-web" && expected != nil {
		if !runtimeMetadataMutationMatchesCurrent(auth, expected) {
			reusable := chatGPTWebRequestRefreshResultReusable(lock, provider, expected, auth) ||
				chatGPTWebRefreshLineageMatches(expected, auth)
			if !reusable {
				m.mu.Unlock()
				return nil, runtimeAuthInstanceRetiredError()
			}
			lock.remember(provider, expected, auth)
		}
		if auth.Disabled || auth.Status == StatusDisabled || !auth.LifecycleRefreshable() {
			current := auth.Clone()
			errUnavailable := newChatGPTWebRefreshStateUnavailableError(auth)
			m.mu.Unlock()
			return current, errUnavailable
		}
	}
	exec := m.executors[auth.Provider]
	if exec == nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("%s executor not found", provider)
	}
	auth.bindExecutorOwner(exec)
	if failedAccessToken != "" {
		if currentToken := authAccessToken(auth); currentToken != "" && currentToken != failedAccessToken {
			current := auth.Clone()
			m.mu.Unlock()
			if provider == "chatgpt-web" && requestUnauthorized {
				return m.validateExistingChatGPTWebUnauthorizedRefresh(
					ctx,
					lock,
					exec,
					failedAccessToken,
					expected,
					current,
				)
			}
			return current, nil
		}
	}
	if auth.codexRefreshBlocked() {
		m.mu.Unlock()
		return nil, ErrOperatorCredentialDisabled
	}
	if provider == "chatgpt-web" && expected != nil {
		if sharedFailure, ok := lock.failure(provider, expected); ok {
			m.mu.Unlock()
			return nil, sharedFailure
		}
	}
	baseline := auth.Clone()
	refreshInput := auth.Clone()
	ctx = m.codexRefreshContextLocked(ctx, auth)
	refreshCtx, releaseRefresh, active := m.beginRefreshExecutionLocked(
		ctx,
		auth,
	)
	m.mu.Unlock()
	if !active {
		return nil, runtimeAuthInstanceRetiredError()
	}
	var updated *Auth
	var errRefresh error
	revoked, _ := refreshCtx.Value(chatGPTWebRevokedAccessTokenContextKey{}).(bool)
	if handler, ok := exec.(RevokedAccessTokenHandler); ok && provider == "chatgpt-web" && requestUnauthorized && revoked {
		updated, errRefresh = handler.RejectRevokedAccessToken(refreshInput)
	} else {
		resolvedRefreshInput, errProxy := m.ResolveProxyAuth(refreshCtx, refreshInput)
		if errProxy != nil {
			retiredDuringRefresh := releaseRefresh()
			if retiredDuringRefresh || runtimeAuthInstanceRetiredContext(refreshCtx) {
				return nil, runtimeAuthInstanceRetiredError()
			}
			return nil, errProxy
		}
		refreshInput = resolvedRefreshInput
		updated, errRefresh = refreshExecutorCredential(refreshCtx, exec, refreshInput, baseline)
	}
	if errRefresh == nil && provider == "chatgpt-web" {
		if requestUnauthorized {
			if validator, ok := exec.(UnauthorizedRequestRefreshValidator); ok {
				m.observeChatGPTWebRequestRefreshToken(failedAccessToken, updated)
				updated, errRefresh = validator.ValidateUnauthorizedRequestRefresh(refreshCtx, failedAccessToken, baseline, updated)
				if errRefresh == nil {
					m.chatGPTWebRequestRefreshMetrics.observeOutcome(ChatGPTWebRequestRefreshOutcomeProbeSucceeded)
				}
			} else {
				errRefresh = errors.New("chatgpt-web executor cannot validate a replacement access token")
				updated = nil
			}
		}
	}
	if errRefresh != nil {
		m.recordCodexRefreshFailure(ctx, baseline, errRefresh)
		errRefresh = m.reportProxyFailure(refreshCtx, refreshInput, errRefresh)
	}
	retiredDuringRefresh := releaseRefresh()
	if retiredDuringRefresh || runtimeAuthInstanceRetiredContext(refreshCtx) {
		if errRefresh == nil {
			if current, ok := m.concurrentRequestRefreshResult(lock, auth, id, provider, failedAccessToken, updated, requestUnauthorized); ok {
				if provider == "chatgpt-web" && requestUnauthorized {
					return m.validateExistingChatGPTWebUnauthorizedRefresh(ctx, lock, exec, failedAccessToken, auth, current)
				}
				lock.remember(provider, auth, current)
				return current, nil
			}
		}
		return nil, runtimeAuthInstanceRetiredError()
	}
	if errRefresh != nil {
		return m.handleRequestRefreshFailure(ctx, lock, provider, failedRequestRefresh{
			auth: auth, baseline: baseline, input: refreshInput, updated: updated, err: errRefresh,
		}, validate)
	}
	// Check the linked source before saving even a grant-only rotation.
	if updated == nil && !isCodexRefreshSource(baseline) {
		updated = refreshInput
	}
	if validate != nil && updated != nil {
		if errValidate := validate(updated); errValidate != nil {
			if isCodexRefreshSource(baseline) && baseline.CodexRefreshGrant() != "" {
				m.recordCodexRefreshFailure(ctx, baseline, &codex.RefreshOutcomeUnknownError{Stage: "identity"})
			}
			return nil, errValidate
		}
	}
	if errResult := m.checkCodexRefreshResult(ctx, baseline, updated); errResult != nil {
		return nil, errResult
	}
	carryRuntimeProxy(refreshInput, updated)
	if updated.Runtime == nil {
		updated.Runtime = baseline.Runtime
	}
	now := time.Now()
	updated.LastRefreshedAt = now
	updated.NextRefreshAfter = time.Time{}
	updated.LastError = nil
	updated.UpdatedAt = now
	if m.shouldRefresh(updated, now) {
		updated.NextRefreshAfter = now.Add(refreshIneffectiveBackoff)
	}

	saved, errUpdate := m.applyRefreshedAuthDurably(ctx, provider, auth, baseline, updated, time.Time{})
	if errUpdate != nil {
		m.recordCodexRefreshFailure(ctx, baseline, errCodexRefreshPersistence)
		return nil, errUpdate
	}
	if saved == nil {
		if provider == "chatgpt-web" {
			if current, ok := m.concurrentRequestRefreshResult(lock, auth, id, provider, failedAccessToken, updated, requestUnauthorized); ok {
				if requestUnauthorized {
					return m.validateExistingChatGPTWebUnauthorizedRefresh(ctx, lock, exec, failedAccessToken, auth, current)
				}
				lock.remember(provider, auth, current)
				return current, nil
			}
		}
		return nil, fmt.Errorf("%s auth changed during refresh", provider)
	}
	lock.remember(provider, auth, saved)
	return saved, nil
}

// An unsuccessful refresh may still carry an update that must be persisted.
type failedRequestRefresh struct {
	auth, baseline, input, updated *Auth
	err                            error
}

func (m *Manager) handleRequestRefreshFailure(ctx context.Context, lock *authRequestRefreshLock, provider string, failure failedRequestRefresh, validate func(*Auth) error) (*Auth, error) {
	auth, baseline, refreshInput, updated, errRefresh := failure.auth, failure.baseline, failure.input, failure.updated, failure.err
	if updated != nil && persistAuthUpdateForError(errRefresh) {
		if validate != nil {
			if errValidate := validate(updated); errValidate != nil {
				return nil, errValidate
			}
		}
		carryRuntimeProxy(refreshInput, updated)
		if updated.Runtime == nil {
			updated.Runtime = baseline.Runtime
		}
		if chatGPTWebRequestRefreshOutcome(errRefresh) != ChatGPTWebRequestRefreshOutcomeProbeTransient {
			updated.NextRefreshAfter = time.Time{}
		}
		updated.UpdatedAt = time.Now()
		saved, errUpdate := m.applyRefreshedAuthDurably(ctx, provider, auth, baseline, updated, time.Time{})
		if errUpdate != nil {
			return nil, errUpdate
		}
		if saved == nil {
			return nil, fmt.Errorf("%s auth changed during refresh", provider)
		}
		lock.remember(provider, auth, saved)
		return saved, errRefresh
	}
	if provider == "chatgpt-web" && !errors.Is(errRefresh, context.Canceled) && !errors.Is(errRefresh, context.DeadlineExceeded) {
		lock.rememberFailure(provider, auth, errRefresh)
	}
	if skipAuthResultForError(errRefresh) {
		return nil, errRefresh
	}
	if provider == "antigravity" && isInvalidGrantError(errRefresh) {
		result := resultForAuth(auth, auth.Provider, "", false)
		result.Error = &Error{
			Code:       "invalid_grant",
			Message:    errRefresh.Error(),
			HTTPStatus: statusCodeFromError(errRefresh),
			Retryable:  false,
		}
		m.markExecutionResult(ctx, result)
	}
	return nil, errRefresh
}

func (m *Manager) validateExistingChatGPTWebUnauthorizedRefresh(
	ctx context.Context,
	lock *authRequestRefreshLock,
	exec ProviderExecutor,
	failedAccessToken string,
	previous *Auth,
	current *Auth,
) (*Auth, error) {
	validator, ok := exec.(UnauthorizedRequestRefreshValidator)
	if !ok || validator == nil {
		return nil, errors.New("chatgpt-web executor cannot validate a replacement access token")
	}
	m.observeChatGPTWebRequestRefreshToken(failedAccessToken, current)
	validated, errValidate := validator.ValidateUnauthorizedRequestRefresh(
		ctx,
		failedAccessToken,
		previous,
		current,
	)
	if errValidate == nil {
		m.chatGPTWebRequestRefreshMetrics.observeOutcome(ChatGPTWebRequestRefreshOutcomeProbeSucceeded)
	} else {
		errValidate = m.reportProxyFailure(ctx, current, errValidate)
	}
	if validated == nil {
		if errValidate != nil {
			return nil, errValidate
		}
		return nil, errors.New("chatgpt-web credential validation returned no credential")
	}
	if errValidate != nil && !persistAuthUpdateForError(errValidate) {
		return nil, errValidate
	}
	carryRuntimeProxy(current, validated)
	if validated.Runtime == nil {
		validated.Runtime = current.Runtime
	}
	validated.UpdatedAt = time.Now()
	saved, errUpdate := m.applyRefreshedAuthDurably(
		ctx,
		"chatgpt-web",
		current,
		current,
		validated,
		time.Time{},
	)
	if errUpdate != nil {
		return nil, errUpdate
	}
	if saved == nil {
		return nil, runtimeAuthInstanceRetiredError()
	}
	if lock != nil {
		lock.remember("chatgpt-web", previous, saved)
		lock.remember("chatgpt-web", current, saved)
	}
	return saved, errValidate
}
