package auth

import (
	"context"
	"errors"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/sjson"
)

func (m *Manager) executeStreamMixedOnce(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, requestAttempt int, maxRetryCredentials int, defaultRequestRetry int, roundState *requestRoundState) (*cliproxyexecutor.StreamResult, error) {
	if len(providers) == 0 {
		return nil, &Error{Code: "provider_not_found", Message: "no provider supplied"}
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
				return nil, roundState.lastErr
			}
			return nil, &Error{Code: "request_body_released", Message: "request body released; retry disabled"}
		}
		cliproxyexecutor.AddResponseGuardExclusions(ctx, roundState.tried)
		selectionStarted := time.Now()
		requestSlotBefore := opts.AuthRequestSlot.ReservationDurationNanos()
		opts = m.withSessionAffinityResultSnapshot(ctx, providers, routeModel, opts, req.Payload)
		auth, executor, provider, errPick := m.pickStreamCredential(ctx, providers, routeModel, req, opts, roundState, pickAllowed, strictSessionAffinity)
		observeImageRequestSelectionPhases(opts.Metadata, opts.AuthRequestSlot, selectionStarted, requestSlotBefore)
		if errPick != nil {
			if chatGPTWebImageQuotaRefreshPendingError(errPick) {
				return nil, errPick
			}
			if _, isAvailabilityBlocker := availabilityBlockerResetIn(errPick); isAvailabilityBlocker {
				return nil, m.preferEarlierRoundAvailabilityError(errPick, roundState)
			}
			if roundState.lastErr != nil {
				return nil, roundState.lastErr
			}
			return nil, video.selectionError(errPick, requestAttempt)
		}
		if !video.canExecute(m, auth, provider, executor) {
			return nil, invalidVideoRequest()
		}
		selectedCatalog := captureCodexCatalog(auth)
		commitImmediateAuthRequestReservation(executor, opts.AuthRequestSlot)
		roundState.tried[auth.ID] = struct{}{}
		resolvedAuth, errProxy := m.ResolveProxyAuth(ctx, auth)
		if errProxy != nil {
			roundState.markAttempted(auth)
			if strictSessionAffinity {
				return nil, withAuthErrorResponseSource(errProxy, auth, provider)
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
				return nil, withAuthErrorResponseSource(errPrepare, auth, provider)
			}
			if errCtx := execCtx.Err(); errCtx != nil {
				return nil, withAuthErrorResponseSource(errCtx, auth, provider)
			}
			if isRuntimeAuthInstanceRetiredError(errPrepare) {
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return nil, withAuthErrorResponseSource(errWait, auth, provider)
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
					return nil, withAuthErrorResponseSource(errPrepare, auth, provider)
				}
			}
			if strictSessionAffinity {
				return nil, withAuthErrorResponseSource(errPrepare, auth, provider)
			}
			roundState.setLastError(auth, errPrepare)
			continue
		}
		if !video.canExecute(m, preparedAuth, provider, executor) {
			return nil, invalidVideoRequest()
		}
		carryRuntimeProxy(auth, preparedAuth)
		auth = preparedAuth
		publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
		opts = withSelectedAuthInstanceMetadata(opts, auth)
		models, pooled, aliasResult, routing := m.preparedExecutionModelsWithAlias(auth, routeModel, opts)
		routing = routing.withCodexCatalog(selectedCatalog)
		if len(models) == 0 {
			if strictSessionAffinity {
				return nil, withAuthErrorResponseSource(newStrictSessionAffinityError("session bound auth has no executable models"), auth, provider)
			}
			continue
		}
		execReq := sanitizeDownstreamWebsocketFallbackRequest(execCtx, auth, req)
		didRefreshOnUnauthorized := refreshedOnUnauthorized
		unregisterAttemptRelease := registerRequestBodyReleaseCallback(execCtx, opts, func([]byte) {
			execReq.Payload = nil
			opts.OriginalRequest = nil
		})
		if !requestBodyReplayable(execCtx, opts) {
			unregisterAttemptRelease()
			return nil, withAuthErrorResponseSource(&Error{Code: "request_body_released", Message: "request body released; retry disabled"}, auth, provider)
		}
		auth.bindExecutorOwner(executor)
		runtimeCtx, releaseExecution, active := auth.BeginRuntimeExecution(execCtx)
		if !active {
			unregisterAttemptRelease()
			releaseRetiredAuthRequestSlot(opts)
			roundState.forgetRetiredAttempt(auth)
			if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
				return nil, withAuthErrorResponseSource(errWait, auth, provider)
			}
			continue
		}
		roundState.markAttempted(auth)
		streamResult, errStream := m.executeStreamWithModelPool(runtimeCtx, execCtx, executor, auth, providers, provider, execReq, opts, routeModel, models, pooled, aliasResult, releaseExecution, routing)
		unregisterAttemptRelease()
		if errStream != nil {
			retiredDuringExecution := releaseExecution()
			if video.stopped(execCtx, errStream) || cliproxyexecutor.SingleAttempt(execCtx) {
				return nil, withAuthErrorResponseSource(errStream, auth, provider)
			}
			if retiredDuringExecution {
				releaseRetiredAuthRequestSlot(opts)
				roundState.forgetRetiredAttempt(auth)
				if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
					return nil, withAuthErrorResponseSource(errWait, auth, provider)
				}
				continue
			}
			if errCtx := execCtx.Err(); errCtx != nil {
				return nil, withAuthErrorResponseSource(errCtx, auth, provider)
			}
			if cliproxyexecutor.IsImageExecutionCapacityError(errStream) {
				roundState.blockProvider(provider)
				roundState.setLastError(auth, errStream)
				if strictSessionAffinity || !requestBodyReplayable(execCtx, opts) {
					return nil, withAuthErrorResponseSource(errStream, auth, provider)
				}
				continue
			}
			markDeferredFailure := deferUnauthorizedStreamResult(auth, errStream)
			if requestBodyReplayable(execCtx, opts) {
				refreshed, attemptedRefresh, errRefresh := m.tryRefreshAfterUnauthorized(execCtx, executor, auth, errStream, didRefreshOnUnauthorized)
				if attemptedRefresh {
					didRefreshOnUnauthorized = true
				}
				if errRefresh != nil {
					if video.stopped(execCtx, errRefresh) {
						return nil, withAuthErrorResponseSource(errRefresh, auth, provider)
					}
					if errCtx := execCtx.Err(); errCtx != nil {
						return nil, withAuthErrorResponseSource(errCtx, auth, provider)
					}
					errStream = errRefresh
					markDeferredFailure = true
				} else if attemptedRefresh {
					if !video.canExecute(m, refreshed, provider, executor) {
						return nil, invalidVideoRequest()
					}
					carryRuntimeProxy(auth, refreshed)
					auth = refreshed
					publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
					opts = withSelectedAuthInstanceMetadata(opts, auth)
					auth.bindExecutorOwner(executor)
					if errLimit := m.acquireAdditionalAuthRequest(auth, executor, opts.AuthRequestSlot); errLimit != nil {
						errStream = errLimit
						markDeferredFailure = false
					} else {
						retryCtx, releaseRetry, retryActive := auth.BeginRuntimeExecution(execCtx)
						if !retryActive {
							releaseRetiredAuthRequestSlot(opts)
							roundState.forgetRetiredAttempt(auth)
							if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
								return nil, withAuthErrorResponseSource(errWait, auth, provider)
							}
							continue
						}
						streamResult, errStream = m.executeStreamWithModelPool(retryCtx, execCtx, executor, auth, providers, provider, execReq, opts, routeModel, models, pooled, aliasResult, releaseRetry, routing)
						if errStream == nil {
							return streamResult, nil
						}
						retiredDuringRetry := releaseRetry()
						if video.stopped(execCtx, errStream) {
							return nil, withAuthErrorResponseSource(errStream, auth, provider)
						}
						if retiredDuringRetry {
							releaseRetiredAuthRequestSlot(opts)
							roundState.forgetRetiredAttempt(auth)
							if errWait := waitForRetiredAuthInstanceCleanup(execCtx, auth); errWait != nil {
								return nil, withAuthErrorResponseSource(errWait, auth, provider)
							}
							continue
						}
						if errCtx := execCtx.Err(); errCtx != nil {
							return nil, withAuthErrorResponseSource(errCtx, auth, provider)
						}
						markDeferredFailure = deferUnauthorizedStreamResult(auth, errStream)
					}
				}
			}
			if markDeferredFailure && !skipAuthResultForError(errStream) {
				resultModel := routeModel
				if len(models) > 0 {
					resultModel = m.stateModelForExecution(auth, routeModel, models[0], pooled)
				}
				resultModel = executionResultModelForError(resultModel, errStream)
				result := resultForAuth(auth, provider, resultModel, false)
				result.Error = executionResultError(auth, errStream)
				result.Error.Code = executionResultErrorCode(errStream)
				if statusErr, ok := errors.AsType[cliproxyexecutor.StatusError](errStream); ok && statusErr != nil {
					result.Error.HTTPStatus = statusErr.StatusCode()
				}
				result.RetryAfter = retryAfterFromError(errStream)
				m.markExecutionResult(execCtx, result, opts)
			}
			triggerChatGPTWebUnauthorizedRequestRefresh(errStream)
			if cliproxyexecutor.SingleAttempt(ctx) || isResponsesCompactRequestFaultError(opts, errStream) || m.isRequestInvalidError(errStream, ctx) {
				return nil, withAuthErrorResponseSource(errStream, auth, provider)
			}
			if strictSessionAffinity {
				return nil, withAuthErrorResponseSource(errStream, auth, provider)
			}
			roundState.setLastError(auth, errStream)
			if !requestBodyReplayable(execCtx, opts) {
				return nil, withAuthErrorResponseSource(errStream, auth, provider)
			}
			continue
		}
		return streamResult, nil
	}
}

func sanitizeDownstreamWebsocketFallbackRequest(ctx context.Context, auth *Auth, req cliproxyexecutor.Request) cliproxyexecutor.Request {
	if !cliproxyexecutor.DownstreamWebsocket(ctx) || authWebsocketsEnabled(auth) || len(req.Payload) == 0 {
		return req
	}
	updated, errDelete := sjson.DeleteBytes(req.Payload, "generate")
	if errDelete != nil {
		return req
	}
	req.Payload = updated
	return req
}
