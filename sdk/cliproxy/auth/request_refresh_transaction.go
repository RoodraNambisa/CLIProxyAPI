package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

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

	request := requestRefresh{provider: provider, failedToken: failedAccessToken, expected: expected, validate: validate, unauthorized: requestUnauthorized}

	lockIDs := []string{id}
	if provider == "chatgpt-web" {
		lockSource := expected
		if lockSource == nil {
			m.mu.RLock()
			lockSource = m.credentials.get(id)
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

	request.lock = lock
	return m.refreshWithRequestLock(ctx, id, request)
}

type requestRefresh struct {
	provider, failedToken string
	expected              *Auth
	validate              func(*Auth) error
	unauthorized          bool
	lock                  *authRequestRefreshLock
}

func (m *Manager) refreshWithRequestLock(ctx context.Context, id string, request requestRefresh) (*Auth, error) {
	provider, expected, validate := request.provider, request.expected, request.validate
	lock, failedAccessToken, requestUnauthorized := request.lock, request.failedToken, request.unauthorized
	m.mu.Lock()
	auth := m.credentials.get(id)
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

	ctx, refreshCtx, attempt := m.beginCredentialRefreshLocked(ctx, auth, exec)
	m.mu.Unlock()
	if attempt == nil {
		return nil, runtimeAuthInstanceRetiredError()
	}
	defer attempt.release()
	return m.runRequestRefresh(ctx, refreshCtx, request, attempt)
}

func (m *Manager) runRequestRefresh(ctx, refreshCtx context.Context, request requestRefresh, attempt *credentialRefresh) (*Auth, error) {
	provider, failedAccessToken, requestUnauthorized := request.provider, request.failedToken, request.unauthorized
	exec, auth, baseline, refreshInput := attempt.executor, attempt.current, attempt.baseline, attempt.input
	var updated *Auth
	var errRefresh error
	revoked, _ := refreshCtx.Value(chatGPTWebRevokedAccessTokenContextKey{}).(bool)
	if handler, ok := exec.(RevokedAccessTokenHandler); ok && provider == "chatgpt-web" && requestUnauthorized && revoked {
		updated, errRefresh = handler.RejectRevokedAccessToken(refreshInput)
	} else {
		resolvedRefreshInput, errProxy := m.ResolveProxyAuth(refreshCtx, refreshInput)
		if errProxy != nil {
			retiredDuringRefresh := attempt.release()
			if retiredDuringRefresh || runtimeAuthInstanceRetiredContext(refreshCtx) {
				return nil, runtimeAuthInstanceRetiredError()
			}
			return nil, errProxy
		}
		refreshInput = resolvedRefreshInput
		updated, errRefresh = refreshExecutorCredential(refreshCtx, exec, refreshInput, baseline)
	}
	if errRefresh == nil && provider == "chatgpt-web" && requestUnauthorized {
		validator, canValidate := exec.(UnauthorizedRequestRefreshValidator)
		if !canValidate {
			errRefresh = errors.New("chatgpt-web executor cannot validate a replacement access token")
			updated = nil
		} else {
			m.observeChatGPTWebRequestRefreshToken(failedAccessToken, updated)
			updated, errRefresh = validator.ValidateUnauthorizedRequestRefresh(refreshCtx, failedAccessToken, baseline, updated)
			if errRefresh == nil {
				m.chatGPTWebRequestRefreshMetrics.observeOutcome(ChatGPTWebRequestRefreshOutcomeProbeSucceeded)
			}
		}
	}
	if errRefresh != nil {
		m.recordCodexRefreshFailure(ctx, baseline, errRefresh)
		errRefresh = m.reportProxyFailure(refreshCtx, refreshInput, errRefresh)
	}
	retiredDuringRefresh := attempt.release()
	if retiredDuringRefresh || runtimeAuthInstanceRetiredContext(refreshCtx) {
		if errRefresh == nil {
			return m.reuseConcurrentRefresh(ctx, request, attempt, updated, runtimeAuthInstanceRetiredError())
		}
		return nil, runtimeAuthInstanceRetiredError()
	}
	if errRefresh != nil {
		return m.handleRequestRefreshFailure(ctx, request.lock, provider, failedRequestRefresh{auth: auth, baseline: baseline, input: refreshInput, updated: updated, err: errRefresh}, request.validate)
	}
	attempt.input = refreshInput
	return m.saveRequestRefresh(ctx, request, attempt, updated)
}

// A competing refresh can win either before releasing the runtime lease or
// during durable commit. Both paths must apply the same validation policy.
func (m *Manager) reuseConcurrentRefresh(ctx context.Context, request requestRefresh, attempt *credentialRefresh, updated *Auth, conflict error) (*Auth, error) {
	lock, auth, provider := request.lock, attempt.current, request.provider
	current, ok := m.concurrentRequestRefreshResult(lock, auth, auth.ID, provider, request.failedToken, updated, request.unauthorized)
	if !ok {
		return nil, conflict
	}
	if provider == "chatgpt-web" && request.unauthorized {
		return m.validateExistingChatGPTWebUnauthorizedRefresh(ctx, lock, attempt.executor, request.failedToken, auth, current)
	}
	lock.remember(provider, auth, current)
	return current, nil
}

func (m *Manager) saveRequestRefresh(ctx context.Context, request requestRefresh, attempt *credentialRefresh, updated *Auth) (*Auth, error) {
	auth, baseline, refreshInput := attempt.current, attempt.baseline, attempt.input
	validate, provider, lock := request.validate, request.provider, request.lock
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
	m.stampSuccessfulRefresh(updated, baseline, time.Now())
	saved, errUpdate := m.applyRefreshedAuthDurably(ctx, provider, auth, baseline, updated, time.Time{})
	if errUpdate != nil {
		m.recordCodexRefreshFailure(ctx, baseline, errCodexRefreshPersistence)
		return nil, errUpdate
	}
	if saved == nil {
		if provider == "chatgpt-web" {
			return m.reuseConcurrentRefresh(ctx, request, attempt, updated, fmt.Errorf("%s auth changed during refresh", provider))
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
