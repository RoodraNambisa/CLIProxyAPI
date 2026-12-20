package auth

import (
	"context"
	"errors"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func (m *Manager) executeMixedOnce(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, requestAttempt int, maxRetryCredentials int, defaultRequestRetry int, roundState *requestRoundState) (cliproxyexecutor.Response, error) {
	if len(providers) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	roundState = roundState.ensure()
	routeModel := req.Model
	opts = ensureRequestedModelMetadata(opts, routeModel)
	opts = setSelectionAttemptMetadata(opts, requestAttempt)
	opts = withImageGenerationResultState(req, opts)
	opts.AuthRequestSlot = newAuthRequestSlot(opts.ExecutionDiagnostics, opts.ExecutionMetrics)
	defer opts.AuthRequestSlot.AbandonReservation()
	strictSessionAffinity := m.strictSessionAffinityForRequest(ctx, req, opts)
	video := videoRoute(opts)
	pickAllowed := video.filter(m, m.requestRoundPickAllowed(ctx, roundState, maxRetryCredentials, requestAttempt, defaultRequestRetry))
	unregisterRelease := registerRequestBodyReleaseCallback(ctx, opts, func([]byte) {
		req.Payload = nil
		opts.OriginalRequest = nil
	})
	defer unregisterRelease()
	for {
		if !requestBodyReplayable(ctx, opts) {
			if roundState.lastErr != nil {
				return cliproxyexecutor.Response{}, roundState.lastErr
			}
			return cliproxyexecutor.Response{}, &Error{Code: "request_body_released", Message: "request body released; retry disabled"}
		}
		cliproxyexecutor.AddResponseGuardExclusions(ctx, roundState.tried)
		selectionStarted := time.Now()
		requestSlotBefore := opts.AuthRequestSlot.ReservationDurationNanos()
		opts = m.withSessionAffinityResultSnapshot(ctx, providers, routeModel, opts, req.Payload)
		auth, executor, provider, errPick := m.pickNextMixedWithImageToolFallback(ctx, providers, routeModel, req, opts, roundState.tried, pickAllowed)
		observeImageRequestSelectionPhases(opts.Metadata, opts.AuthRequestSlot, selectionStarted, requestSlotBefore)
		if errPick != nil {
			if chatGPTWebImageQuotaRefreshPendingError(errPick) {
				return cliproxyexecutor.Response{}, errPick
			}
			if _, isAvailabilityBlocker := availabilityBlockerResetIn(errPick); isAvailabilityBlocker {
				return cliproxyexecutor.Response{}, m.preferEarlierRoundAvailabilityError(errPick, roundState)
			}
			if roundState.lastErr != nil {
				return cliproxyexecutor.Response{}, roundState.lastErr
			}
			return cliproxyexecutor.Response{}, video.selectionError(errPick, requestAttempt)
		}
		if !video.canExecute(m, auth, provider, executor) {
			return cliproxyexecutor.Response{}, invalidVideoRequest()
		}
		selectedCatalog := captureCodexCatalog(auth)
		commitImmediateAuthRequestReservation(executor, opts.AuthRequestSlot)
		roundState.tried[auth.ID] = struct{}{}
		resolvedAuth, errProxy := m.ResolveProxyAuth(ctx, auth)
		if errProxy != nil {
			roundState.markAttempted(auth)
			if strictSessionAffinity {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errProxy, auth, provider)
			}
			roundState.setLastError(auth, errProxy)
			continue
		}
		auth = resolvedAuth

		entry := logEntryWithRequestID(ctx)
		debugLogAuthSelection(entry, auth, provider, req.Model)
		publishSelectedAuthMetadata(ctx, opts.Metadata, auth, provider)
		opts = withSelectedAuthInstanceMetadata(opts, auth)

		execCtx := ctx
		if rt := m.roundTripperFor(auth); rt != nil {
			execCtx = context.WithValue(execCtx, roundTripperContextKey{}, rt)
			execCtx = context.WithValue(execCtx, "cliproxy.roundtripper", rt)
		}
		preparedAuth, refreshedOnUnauthorized, errPrepare := m.prepareRequestAuthWithUnauthorizedRefresh(execCtx, executor, auth, opts)
		if errPrepare != nil {
			if video.stopped(execCtx, errPrepare) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errPrepare, auth, provider)
			}
			if errCtx := execCtx.Err(); errCtx != nil {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
			}
			if isRuntimeAuthInstanceRetiredError(errPrepare) {
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
				}
				continue
			}
			attempt := mixedAuthFailure{auth: auth, provider: provider, model: routeModel, opts: &opts}
			if failure, stop := m.handleMixedPrepareFailure(ctx, execCtx, attempt, roundState, strictSessionAffinity, errPrepare); stop {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(failure, auth, provider)
			}
			continue
		}
		if !video.canExecute(m, preparedAuth, provider, executor) {
			return cliproxyexecutor.Response{}, invalidVideoRequest()
		}
		carryRuntimeProxy(auth, preparedAuth)
		auth = preparedAuth
		publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
		opts = withSelectedAuthInstanceMetadata(opts, auth)

		models, pooled, aliasResult, routing := m.preparedExecutionModelsWithAlias(auth, routeModel, opts)
		routing = routing.withCodexCatalog(selectedCatalog)
		if len(models) == 0 {
			if strictSessionAffinity {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(newStrictSessionAffinityError("session bound auth has no executable models"), auth, provider)
			}
			continue
		}
		baseReq := sanitizeDownstreamWebsocketFallbackRequest(execCtx, auth, req)
		var authErr error
		didRefreshOnUnauthorized := refreshedOnUnauthorized
		for modelIndex, upstreamModel := range models {
			if !requestBodyReplayable(execCtx, opts) {
				break
			}
			if modelIndex > 0 {
				if errLimit := m.acquireAdditionalAuthRequest(auth, executor, opts.AuthRequestSlot); errLimit != nil {
					authErr = errLimit
					break
				}
			}
			resultModel := m.stateModelForExecution(auth, routeModel, upstreamModel, pooled)
			execReq := baseReq
			execReq.Model = upstreamModel
			execReq = attachResolvedAPIKeyModelInfo(routing, execReq, auth, effectiveExecutionRouteModel(routeModel, opts), upstreamModel)
			unregisterAttemptRelease := registerRequestBodyReleaseCallback(execCtx, opts, func([]byte) {
				execReq.Payload = nil
				opts.OriginalRequest = nil
			})
			if !requestBodyReplayable(execCtx, opts) {
				unregisterAttemptRelease()
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(&Error{Code: "request_body_released", Message: "request body released; retry disabled"}, auth, provider)
			}
			auth.bindExecutorOwner(executor)
			runtimeCtx, releaseExecution, active := auth.BeginRuntimeExecution(execCtx)
			if !active {
				unregisterAttemptRelease()
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
				}
				break
			}
			roundState.markAttempted(auth)
			runtimeCtx = cliproxyexecutor.WithUpstreamAttemptSlot(runtimeCtx, opts.AuthRequestSlot)
			opts = m.withResponseGuardAttempt(runtimeCtx, auth, execReq, opts)
			runtimeCtx = cliproxyexecutor.WithResponseGuardAttempt(runtimeCtx, opts.ResponseGuard)
			resp, errExec := executeProviderRequest(runtimeCtx, executor, auth, execReq, opts)
			retiredDuringExecution := releaseExecution()
			if !retiredDuringExecution {
				errExec = recordExecutionAttemptError(runtimeCtx, auth, provider, errExec)
			}
			unregisterAttemptRelease()
			if video.stopped(execCtx, errExec) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
			}
			if errExec == nil {
				if !retiredDuringExecution {
					m.markExecutionResult(execCtx, successfulExecutionResultForAuth(auth, provider, resultModel, opts))
					m.bindSessionAffinity(ctx, providers, routeModel, opts, auth)
				}
				m.rewriteClientResponseModel(execCtx, auth, opts, &resp, aliasResult)
				return resp, nil
			}
			if retiredDuringExecution {
				if cliproxyexecutor.SingleAttempt(execCtx) {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
				}
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
				}
				authErr = nil
				break
			}
			if errCtx := execCtx.Err(); errCtx != nil {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
			}
			if cliproxyexecutor.IsImageExecutionCapacityError(errExec) {
				roundState.blockProvider(provider)
				authErr = errExec
				break
			}
			action, matchedAction := m.matchRequestScopedErrorAction(execCtx, auth, opts, errExec)
			if !matchedAction && errExec != nil && requestBodyReplayable(execCtx, opts) {
				refreshed, attemptedRefresh, errRefresh := m.tryRefreshAfterUnauthorized(execCtx, executor, auth, errExec, didRefreshOnUnauthorized)
				if attemptedRefresh {
					didRefreshOnUnauthorized = true
				}
				if errRefresh != nil {
					if video.stopped(execCtx, errRefresh) {
						return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errRefresh, auth, provider)
					}
					if errCtx := execCtx.Err(); errCtx != nil {
						return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
					}
					errExec = errRefresh
				} else if attemptedRefresh {
					if !video.canExecute(m, refreshed, provider, executor) {
						return cliproxyexecutor.Response{}, invalidVideoRequest()
					}
					carryRuntimeProxy(auth, refreshed)
					auth = refreshed
					publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
					opts = withSelectedAuthInstanceMetadata(opts, auth)
					auth.bindExecutorOwner(executor)
					if errLimit := m.acquireAdditionalAuthRequest(auth, executor, opts.AuthRequestSlot); errLimit != nil {
						authErr = errLimit
						break
					}
					retryCtx, releaseRetry, retryActive := auth.BeginRuntimeExecution(execCtx)
					if !retryActive {
						releaseRetiredAuthRequestSlot(opts)
						roundState.forgetRetiredAttempt(auth)
						if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
							return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
						}
						authErr = nil
						break
					}
					retryCtx = cliproxyexecutor.WithUpstreamAttemptSlot(retryCtx, opts.AuthRequestSlot)
					opts = m.withResponseGuardAttempt(retryCtx, auth, execReq, opts)
					retryCtx = cliproxyexecutor.WithResponseGuardAttempt(retryCtx, opts.ResponseGuard)
					resp, errExec = executeProviderRequest(retryCtx, executor, auth, execReq, opts)
					retiredDuringRetry := releaseRetry()
					if !retiredDuringRetry {
						errExec = recordExecutionAttemptError(retryCtx, auth, provider, errExec)
					}
					if video.stopped(execCtx, errExec) {
						return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
					}
					if errExec == nil {
						if !retiredDuringRetry {
							m.markExecutionResult(execCtx, successfulExecutionResultForAuth(auth, provider, resultModel, opts))
							m.bindSessionAffinity(ctx, providers, routeModel, opts, auth)
						}
						m.rewriteClientResponseModel(execCtx, auth, opts, &resp, aliasResult)
						return resp, nil
					}
					if retiredDuringRetry {
						releaseRetiredAuthRequestSlot(opts)
						roundState.forgetRetiredAttempt(auth)
						if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
							return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
						}
						authErr = nil
						break
					}
					if errCtx := execCtx.Err(); errCtx != nil {
						return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
					}
				}
			}
			errExec = m.reportProxyFailure(execCtx, auth, errExec)
			attempt := mixedAuthFailure{auth: auth, provider: provider, model: resultModel, opts: &opts}
			if terminal := m.recordMixedExecutionFailure(execCtx, attempt, errExec, action, matchedAction); terminal != nil {
				return cliproxyexecutor.Response{}, terminal
			}
			triggerChatGPTWebUnauthorizedRequestRefresh(errExec)
			if cliproxyexecutor.SingleAttempt(execCtx) || isResponsesCompactRequestFaultError(opts, errExec) || m.isRequestInvalidError(errExec, ctx) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
			}
			authErr = errExec
			if cliproxyexecutor.IsResponseGuardError(errExec) || isChatGPTWebUnauthorizedRequestError(errExec) {
				break
			}
			if !requestBodyReplayable(execCtx, opts) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
			}
			continue
		}
		if authErr != nil {
			if cliproxyexecutor.SingleAttempt(execCtx) || isResponsesCompactRequestFaultError(opts, authErr) || m.isRequestInvalidError(authErr, ctx) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(authErr, auth, provider)
			}
			if strictSessionAffinity {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(authErr, auth, provider)
			}
			roundState.setLastError(auth, authErr)
			if !requestBodyReplayable(ctx, opts) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(authErr, auth, provider)
			}
			continue
		}
	}
}

type mixedAuthFailure struct {
	auth            *Auth
	provider, model string
	opts            *cliproxyexecutor.Options
}

// A stop decision is independent of how the proxy resolver rewrites the error.
func (m *Manager) handleMixedPrepareFailure(ctx, execCtx context.Context, attempt mixedAuthFailure, roundState *requestRoundState, strictSessionAffinity bool, errPrepare error) (failure error, stop bool) {
	auth, provider, routeModel := attempt.auth, attempt.provider, attempt.model
	errPrepare = m.reportProxyFailure(execCtx, auth, errPrepare)
	roundState.markAttempted(auth)
	result := resultForAuth(auth, provider, routeModel, false)
	result.Error = executionResultError(auth, errPrepare)
	if statusErr, ok := errors.AsType[cliproxyexecutor.StatusError](errPrepare); ok && statusErr != nil {
		result.Error.HTTPStatus = statusErr.StatusCode()
	}
	result.RetryAfter = retryAfterFromError(errPrepare)
	if !skipAuthResultForError(errPrepare) {
		m.markExecutionResult(execCtx, result)
		if guard := requestRebindGuard(*attempt.opts); guard != nil {
			guard.observe(result)
		}
	}
	if isChatGPTWebUnauthorizedRequestError(errPrepare) || (provider == "chatgpt-web" && isUnauthorizedError(errPrepare)) {
		triggerChatGPTWebUnauthorizedRequestRefresh(errPrepare)
		if cliproxyexecutor.SingleAttempt(execCtx) || m.isRequestInvalidError(errPrepare, ctx) {
			return errPrepare, true
		}
	}
	if strictSessionAffinity {
		return errPrepare, true
	}
	roundState.setLastError(auth, errPrepare)
	return nil, false
}

func (m *Manager) recordMixedExecutionFailure(execCtx context.Context, attempt mixedAuthFailure, errExec error, action internalconfig.RequestScopedErrorAction, matchedAction bool) error {
	auth, provider, resultModel := attempt.auth, attempt.provider, attempt.model
	resultModel = executionResultModelForError(resultModel, errExec)
	m.projectFailedImageGenerationQuota(execCtx, auth, provider, resultModel, *attempt.opts)
	result := resultForAuth(auth, provider, resultModel, false)
	result.Error = executionResultError(auth, errExec)
	result.Error.Code = executionResultErrorCode(errExec)
	result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(*attempt.opts, errExec)
	if se, ok := errors.AsType[cliproxyexecutor.StatusError](errExec); ok && se != nil {
		result.Error.HTTPStatus = se.StatusCode()
	}
	if ra := retryAfterFromError(errExec); ra != nil {
		result.RetryAfter = ra
	}
	if !matchedAction {
		action, matchedAction = m.matchRequestScopedErrorAction(execCtx, auth, *attempt.opts, errExec)
	}
	applyRequestScopedActionToResult(action, matchedAction, &result)
	if !skipAuthResultForError(errExec) {
		m.markExecutionResult(execCtx, result, *attempt.opts)
	}
	if matchedAction && (action == internalconfig.RequestScopedActionStop || action == internalconfig.RequestScopedActionStopAndCooldown) {
		return withAuthErrorResponseSource(&requestScopedActionError{error: errExec, action: action}, auth, provider)
	}
	return nil
}

func (m *Manager) executeCountMixedOnce(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, requestAttempt int, maxRetryCredentials int, defaultRequestRetry int, roundState *requestRoundState) (cliproxyexecutor.Response, error) {
	if len(providers) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	roundState = roundState.ensure()
	routeModel := req.Model
	opts = ensureRequestedModelMetadata(opts, routeModel)
	opts = setSelectionAttemptMetadata(opts, requestAttempt)
	opts.AuthRequestSlot = newAuthRequestSlot(opts.ExecutionDiagnostics, opts.ExecutionMetrics)
	defer opts.AuthRequestSlot.AbandonReservation()
	strictSessionAffinity := m.strictSessionAffinityForRequest(ctx, req, opts)
	pickAllowed := m.requestRoundPickAllowed(ctx, roundState, maxRetryCredentials, requestAttempt, defaultRequestRetry)
	unregisterRelease := registerRequestBodyReleaseCallback(ctx, opts, func([]byte) {
		req.Payload = nil
		opts.OriginalRequest = nil
	})
	defer unregisterRelease()
	for {
		if !requestBodyReplayable(ctx, opts) {
			if roundState.lastErr != nil {
				return cliproxyexecutor.Response{}, roundState.lastErr
			}
			return cliproxyexecutor.Response{}, &Error{Code: "request_body_released", Message: "request body released; retry disabled"}
		}
		opts = m.withSessionAffinityResultSnapshot(ctx, providers, routeModel, opts, req.Payload)
		auth, executor, provider, errPick := m.pickNextMixed(ctx, providers, routeModel, opts, roundState.tried, pickAllowed)
		if errPick != nil {
			if chatGPTWebImageQuotaRefreshPendingError(errPick) {
				return cliproxyexecutor.Response{}, errPick
			}
			if _, isAvailabilityBlocker := availabilityBlockerResetIn(errPick); isAvailabilityBlocker {
				return cliproxyexecutor.Response{}, m.preferEarlierRoundAvailabilityError(errPick, roundState)
			}
			if roundState.lastErr != nil {
				return cliproxyexecutor.Response{}, roundState.lastErr
			}
			return cliproxyexecutor.Response{}, errPick
		}
		selectedCatalog := captureCodexCatalog(auth)
		commitImmediateAuthRequestReservation(executor, opts.AuthRequestSlot)
		roundState.tried[auth.ID] = struct{}{}
		resolvedAuth, errProxy := m.ResolveProxyAuth(ctx, auth)
		if errProxy != nil {
			roundState.markAttempted(auth)
			if strictSessionAffinity {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errProxy, auth, provider)
			}
			roundState.setLastError(auth, errProxy)
			continue
		}
		auth = resolvedAuth

		entry := logEntryWithRequestID(ctx)
		debugLogAuthSelection(entry, auth, provider, req.Model)
		publishSelectedAuthMetadata(ctx, opts.Metadata, auth, provider)
		opts = withSelectedAuthInstanceMetadata(opts, auth)

		execCtx := ctx
		if rt := m.roundTripperFor(auth); rt != nil {
			execCtx = context.WithValue(execCtx, roundTripperContextKey{}, rt)
			execCtx = context.WithValue(execCtx, "cliproxy.roundtripper", rt)
		}
		preparedAuth, refreshedOnUnauthorized, errPrepare := m.prepareRequestAuthWithUnauthorizedRefresh(execCtx, executor, auth, opts)
		if errPrepare != nil {
			if errCtx := execCtx.Err(); errCtx != nil {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
			}
			if isRuntimeAuthInstanceRetiredError(errPrepare) {
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
				}
				continue
			}
			errPrepare = m.reportProxyFailure(execCtx, auth, errPrepare)
			roundState.markAttempted(auth)
			result := resultForAuth(auth, provider, routeModel, false)
			result.Error = executionResultError(auth, errPrepare)
			if statusErr, ok := errors.AsType[cliproxyexecutor.StatusError](errPrepare); ok && statusErr != nil {
				result.Error.HTTPStatus = statusErr.StatusCode()
			}
			result.RetryAfter = retryAfterFromError(errPrepare)
			if !skipAuthResultForError(errPrepare) {
				m.markExecutionResult(execCtx, result)
				if guard := requestRebindGuard(opts); guard != nil {
					guard.observe(result)
				}
			}
			if isChatGPTWebUnauthorizedRequestError(errPrepare) || (provider == "chatgpt-web" && isUnauthorizedError(errPrepare)) {
				triggerChatGPTWebUnauthorizedRequestRefresh(errPrepare)
				if cliproxyexecutor.SingleAttempt(execCtx) || m.isRequestInvalidError(errPrepare, ctx) {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errPrepare, auth, provider)
				}
			}
			if strictSessionAffinity {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errPrepare, auth, provider)
			}
			roundState.setLastError(auth, errPrepare)
			continue
		}
		carryRuntimeProxy(auth, preparedAuth)
		auth = preparedAuth
		publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
		opts = withSelectedAuthInstanceMetadata(opts, auth)

		models, pooled, _, routing := m.preparedExecutionModelsWithAlias(auth, routeModel, opts)
		routing = routing.withCodexCatalog(selectedCatalog)
		if len(models) == 0 {
			if strictSessionAffinity {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(newStrictSessionAffinityError("session bound auth has no executable models"), auth, provider)
			}
			continue
		}
		baseReq := sanitizeDownstreamWebsocketFallbackRequest(execCtx, auth, req)
		var authErr error
		didRefreshOnUnauthorized := refreshedOnUnauthorized
		for modelIndex, upstreamModel := range models {
			if !requestBodyReplayable(execCtx, opts) {
				break
			}
			if modelIndex > 0 {
				if errLimit := m.acquireAdditionalAuthRequest(auth, executor, opts.AuthRequestSlot); errLimit != nil {
					authErr = errLimit
					break
				}
			}
			resultModel := m.stateModelForExecution(auth, routeModel, upstreamModel, pooled)
			execReq := baseReq
			execReq.Model = upstreamModel
			execReq = attachResolvedAPIKeyModelInfo(routing, execReq, auth, effectiveExecutionRouteModel(routeModel, opts), upstreamModel)
			unregisterAttemptRelease := registerRequestBodyReleaseCallback(execCtx, opts, func([]byte) {
				execReq.Payload = nil
				opts.OriginalRequest = nil
			})
			if !requestBodyReplayable(execCtx, opts) {
				unregisterAttemptRelease()
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(&Error{Code: "request_body_released", Message: "request body released; retry disabled"}, auth, provider)
			}
			auth.bindExecutorOwner(executor)
			runtimeCtx, releaseExecution, active := auth.BeginRuntimeExecution(execCtx)
			if !active {
				unregisterAttemptRelease()
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
				}
				break
			}
			roundState.markAttempted(auth)
			runtimeCtx = cliproxyexecutor.WithUpstreamAttemptSlot(runtimeCtx, opts.AuthRequestSlot)
			runtimeCtx, captureAttempt := requestcapture.WithAttempt(runtimeCtx, auth.Index, auth.Provider, execReq.Model)
			resp, errExec := executor.CountTokens(runtimeCtx, auth, execReq, opts)
			captureAttempt.End(errExec)
			opts.AuthRequestSlot.FinishReservation()()
			retiredDuringExecution := releaseExecution()
			if !retiredDuringExecution {
				errExec = recordExecutionAttemptError(runtimeCtx, auth, provider, errExec)
			}
			unregisterAttemptRelease()
			if errExec == nil {
				if !retiredDuringExecution {
					m.markExecutionResult(execCtx, resultForAuth(auth, provider, resultModel, true))
					m.bindSessionAffinity(ctx, providers, routeModel, opts, auth)
				}
				return resp, nil
			}
			if retiredDuringExecution {
				if cliproxyexecutor.SingleAttempt(execCtx) {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
				}
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
				}
				authErr = nil
				break
			}
			if errCtx := execCtx.Err(); errCtx != nil {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
			}
			action, matchedAction := m.matchRequestScopedErrorAction(execCtx, auth, opts, errExec)
			if !matchedAction && errExec != nil && requestBodyReplayable(execCtx, opts) {
				refreshed, attemptedRefresh, errRefresh := m.tryRefreshAfterUnauthorized(execCtx, executor, auth, errExec, didRefreshOnUnauthorized)
				if attemptedRefresh {
					didRefreshOnUnauthorized = true
				}
				if errRefresh != nil {
					if errCtx := execCtx.Err(); errCtx != nil {
						return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
					}
					errExec = errRefresh
				} else if attemptedRefresh {
					carryRuntimeProxy(auth, refreshed)
					auth = refreshed
					publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
					opts = withSelectedAuthInstanceMetadata(opts, auth)
					auth.bindExecutorOwner(executor)
					if errLimit := m.acquireAdditionalAuthRequest(auth, executor, opts.AuthRequestSlot); errLimit != nil {
						authErr = errLimit
						break
					}
					retryCtx, releaseRetry, retryActive := auth.BeginRuntimeExecution(execCtx)
					if !retryActive {
						releaseRetiredAuthRequestSlot(opts)
						roundState.forgetRetiredAttempt(auth)
						if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
							return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
						}
						authErr = nil
						break
					}
					retryCtx = cliproxyexecutor.WithUpstreamAttemptSlot(retryCtx, opts.AuthRequestSlot)
					retryCtx, captureAttempt := requestcapture.WithAttempt(retryCtx, auth.Index, auth.Provider, execReq.Model)
					resp, errExec = executor.CountTokens(retryCtx, auth, execReq, opts)
					captureAttempt.End(errExec)
					opts.AuthRequestSlot.FinishReservation()()
					retiredDuringRetry := releaseRetry()
					if !retiredDuringRetry {
						errExec = recordExecutionAttemptError(retryCtx, auth, provider, errExec)
					}
					if errExec == nil {
						if !retiredDuringRetry {
							m.markExecutionResult(execCtx, resultForAuth(auth, provider, resultModel, true))
							m.bindSessionAffinity(ctx, providers, routeModel, opts, auth)
						}
						return resp, nil
					}
					if retiredDuringRetry {
						releaseRetiredAuthRequestSlot(opts)
						roundState.forgetRetiredAttempt(auth)
						if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
							return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errWait, auth, provider)
						}
						authErr = nil
						break
					}
					if errCtx := execCtx.Err(); errCtx != nil {
						return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errCtx, auth, provider)
					}
				}
			}
			errExec = m.reportProxyFailure(execCtx, auth, errExec)
			result := resultForAuth(auth, provider, resultModel, false)
			result.Error = executionResultError(auth, errExec)
			if se, ok := errors.AsType[cliproxyexecutor.StatusError](errExec); ok && se != nil {
				result.Error.HTTPStatus = se.StatusCode()
			}
			if ra := retryAfterFromError(errExec); ra != nil {
				result.RetryAfter = ra
			}
			if !matchedAction {
				action, matchedAction = m.matchRequestScopedErrorAction(execCtx, auth, opts, errExec)
			}
			applyRequestScopedActionToResult(action, matchedAction, &result)
			if !skipAuthResultForError(errExec) {
				m.markExecutionResult(execCtx, result, opts)
			}
			if matchedAction && (action == internalconfig.RequestScopedActionStop || action == internalconfig.RequestScopedActionStopAndCooldown) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(&requestScopedActionError{error: errExec, action: action}, auth, provider)
			}
			triggerChatGPTWebUnauthorizedRequestRefresh(errExec)
			if cliproxyexecutor.SingleAttempt(execCtx) || m.isRequestInvalidError(errExec, ctx) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
			}
			authErr = errExec
			if cliproxyexecutor.IsResponseGuardError(errExec) || isChatGPTWebUnauthorizedRequestError(errExec) {
				break
			}
			if !requestBodyReplayable(execCtx, opts) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(errExec, auth, provider)
			}
			continue
		}
		if authErr != nil {
			if cliproxyexecutor.SingleAttempt(execCtx) || m.isRequestInvalidError(authErr, ctx) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(authErr, auth, provider)
			}
			if strictSessionAffinity {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(authErr, auth, provider)
			}
			roundState.setLastError(auth, authErr)
			if !requestBodyReplayable(ctx, opts) {
				return cliproxyexecutor.Response{}, withAuthErrorResponseSource(authErr, auth, provider)
			}
			continue
		}
	}
}
