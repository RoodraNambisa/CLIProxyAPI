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
	current := m.credentials.get(auth.ID)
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
	return m.executorLife.beginRefresh()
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
	current := m.credentials.get(expected.ID)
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
		m.credentials.updateManagementAuthCatalogLocked(current)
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
	current := m.credentials.get(expected.ID)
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
	current := m.credentials.get(expected.ID)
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
		m.credentials.updateManagementAuthCatalogLocked(current)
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
