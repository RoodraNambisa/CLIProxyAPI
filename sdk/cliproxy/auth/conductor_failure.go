package auth

import (
	"context"
	"errors"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// A stop decision is independent of how the proxy resolver rewrites the error.
func (r *credentialRound) prepareFailure(ctx, execCtx context.Context, c *mixedCredential, errPrepare error) (error, bool) {
	if r.video.stopped(execCtx, errPrepare) {
		return errPrepare, true
	}
	if err := execCtx.Err(); err != nil {
		return err, true
	}
	if isRuntimeAuthInstanceRetiredError(errPrepare) {
		err := r.releaseRetired(execCtx, c.auth)
		return err, err != nil
	}
	m, auth, provider, routeModel := r.manager, c.auth, c.provider, r.req.Model
	errPrepare = m.reportProxyFailure(execCtx, auth, errPrepare)
	r.state.markAttempted(auth)
	result := resultForAuth(auth, provider, routeModel, false)
	result.Error = executionResultError(auth, errPrepare)
	if statusErr, ok := errors.AsType[core.StatusError](errPrepare); ok && statusErr != nil {
		result.Error.HTTPStatus = statusErr.StatusCode()
	}
	result.RetryAfter = retryAfterFromError(errPrepare)
	if !skipAuthResultForError(errPrepare) {
		m.markExecutionResult(execCtx, result)
		if guard := requestRebindGuard(*r.opts); guard != nil {
			guard.observe(result)
		}
	}
	if isChatGPTWebUnauthorizedRequestError(errPrepare) || (provider == "chatgpt-web" && isUnauthorizedError(errPrepare)) {
		triggerChatGPTWebUnauthorizedRequestRefresh(errPrepare)
		if core.SingleAttempt(execCtx) || m.isRequestInvalidError(errPrepare, ctx) {
			return errPrepare, true
		}
	}
	if r.strict {
		return errPrepare, true
	}
	r.state.setLastError(auth, errPrepare)
	return nil, false
}

func (r *credentialRound) recordUnaryFailure(execCtx context.Context, c *mixedCredential, resultModel string, errExec error, action internalconfig.RequestScopedErrorAction, matchedAction bool) error {
	m, auth, provider := r.manager, c.auth, c.provider
	if r.operation != core.RequestOperationCount {
		resultModel = executionResultModelForError(resultModel, errExec)
		m.projectFailedImageGenerationQuota(execCtx, auth, provider, resultModel, *r.opts)
	}
	result := resultForAuth(auth, provider, resultModel, false)
	result.Error = executionResultError(auth, errExec)
	if r.operation != core.RequestOperationCount {
		result.Error.Code = executionResultErrorCode(errExec)
		result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(*r.opts, errExec)
	}
	if se, ok := errors.AsType[core.StatusError](errExec); ok && se != nil {
		result.Error.HTTPStatus = se.StatusCode()
	}
	if ra := retryAfterFromError(errExec); ra != nil {
		result.RetryAfter = ra
	}
	if !matchedAction {
		action, matchedAction = m.matchRequestScopedErrorAction(execCtx, auth, *r.opts, errExec)
	}
	applyRequestScopedActionToResult(action, matchedAction, &result)
	if !skipAuthResultForError(errExec) {
		m.markExecutionResult(execCtx, result, *r.opts)
	}
	if matchedAction && (action == internalconfig.RequestScopedActionStop || action == internalconfig.RequestScopedActionStopAndCooldown) {
		return withAuthErrorResponseSource(&requestScopedActionError{error: errExec, action: action}, auth, provider)
	}
	return nil
}
