package auth

import (
	"context"
	"errors"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Execute performs a non-streaming execution using the configured selector and executor.
// It supports multiple providers for the same model and round-robins the starting provider per model.
func (m *Manager) Execute(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (response cliproxyexecutor.Response, err error) {
	var releaseAdmission func()
	var errAdmission error
	ctx, releaseAdmission, errAdmission = m.beginClientRequest(ctx, req.Payload, true)
	if errAdmission != nil {
		return cliproxyexecutor.Response{}, errAdmission
	}
	defer releaseAdmission()
	ctx = cliproxyexecutor.WithCodexStateSnapshot(coreusage.WithStreamDefault(ctx, false))
	ctx = contextWithGenerateMetadata(ctx, opts)
	ctx = m.withUsageMetadata(ctx, req, opts)
	ctx = cliproxyexecutor.WithResponseGuardRequest(m.WithRoutingPolicySnapshot(ctx))
	ctx = m.withCodexQuotaObservation(ctx)
	ctx, upstreamErrors := withUpstreamErrorHistory(ctx)
	var releaseProducer func()
	ctx, _, releaseProducer, err = m.beginResultPersistenceProducer(ctx)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	defer releaseProducer()
	opts = m.ensureExecutionDiagnostics(opts)
	ctx = cliproxyexecutor.WithRequestUsageOutcome(
		cliproxyexecutor.WithRequestExecutionDiagnostics(ctx, opts.ExecutionDiagnostics), opts.UsageOutcome)
	defer func() {
		err = videoRoute(opts).preferredError(ctx, upstreamErrors, err)
		if timeout := cliproxyexecutor.ImageRequestContextError(ctx, nil); timeout != nil {
			err = withInheritedErrorResponseSource(timeout, err)
		}
		if err != nil {
			err = finalizeErrorResponseSource(opts.Metadata, err)
		}
		m.recordExecutionResultMetrics(opts, err)
		if err != nil {
			opts.UsageOutcome.FinalizeExecutionFailure(err)
			return
		}
		opts.ExecutionDiagnostics.ClearFailure()
		opts.UsageOutcome.FinalizeSuccess()
	}()
	if usesRetiredGeminiCLIExecutionFormat(req, opts) || usesRetiredGeminiCLIProvider(providers) {
		return cliproxyexecutor.Response{}, retiredGeminiCLIAuthError()
	}
	normalized := m.normalizeProviders(providers)
	opts, err = m.copilotRequestOptions(ctx, normalized, req, opts)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	if len(normalized) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	var errPrepare error
	normalized, opts, errPrepare = m.prepareProviderRequests(ctx, normalized, req, opts, cliproxyexecutor.RequestOperationExecute)
	if errPrepare != nil {
		return cliproxyexecutor.Response{}, errPrepare
	}
	strictSessionAffinity := m.strictSessionAffinityForRequest(ctx, req, opts)

	defaultRequestRetry, maxRetryCredentials, maxWait := m.retrySettings(ctx)
	requestRetry := m.maxRequestRetryForProviders(normalized, defaultRequestRetry)
	roundState := newRequestRoundState()

	var lastErr error
	for attempt := 0; ; {
		resp, errExec := m.executeMixedOnce(ctx, cliproxyexecutor.RequestOperationExecute, normalized, req, opts, attempt, maxRetryCredentials, defaultRequestRetry, roundState)
		if errExec == nil {
			return resp, nil
		}
		if videoRoute(opts).stopped(ctx, errExec) {
			return cliproxyexecutor.Response{}, errExec
		}
		if lastErr != nil && emptyCredentialRetryRound(roundState, errExec) {
			break
		}
		lastErr = errExec
		if cliproxyexecutor.SingleAttempt(ctx) || !requestBodyReplayable(ctx, opts) {
			break
		}
		if wait, shouldWait := cooldownWaitFromError(errExec, maxWait); shouldWait {
			if errWait := waitForCooldown(ctx, wait); errWait != nil {
				return cliproxyexecutor.Response{}, withInheritedErrorResponseSource(errWait, errExec)
			}
			if !requestBodyReplayable(ctx, opts) {
				break
			}
			continue
		}
		if strictSessionAffinity || !requestBodyReplayable(ctx, opts) || isResponsesCompactRequestFaultError(opts, errExec) || !shouldRetryRequestRound(errExec, m.requestNonRetryableErrorRules(ctx)) || attempt >= requestRetry {
			break
		}
		if wait, shouldWait := retryAfterWaitFromError(errExec, maxWait); shouldWait {
			if errWait := waitForCooldown(ctx, wait); errWait != nil {
				return cliproxyexecutor.Response{}, withInheritedErrorResponseSource(errWait, errExec)
			}
			if !requestBodyReplayable(ctx, opts) {
				break
			}
		}
		attempt++
		roundState = newRequestRoundState()
	}
	if lastErr != nil {
		if !cliproxyexecutor.SingleAttempt(ctx) && requestBodyReplayable(ctx, opts) && !strictSessionAffinity && videoRoute(opts) == nil && shouldAttemptAntigravityCreditsFallback(m, lastErr, normalized) {
			if resp, ok, errCredits := m.tryAntigravityCreditsExecute(ctx, req, opts); ok {
				return resp, nil
			} else if errCredits != nil {
				lastErr = errCredits
			}
		}
		return cliproxyexecutor.Response{}, finalAuthSelectionError(lastErr)
	}
	return cliproxyexecutor.Response{}, &Error{Code: "auth_not_found", Message: "no auth available"}
}

// ExecuteCount performs a non-streaming execution using the configured selector and executor.
// It supports multiple providers for the same model and round-robins the starting provider per model.
func (m *Manager) ExecuteCount(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (response cliproxyexecutor.Response, err error) {
	var releaseAdmission func()
	var errAdmission error
	ctx, releaseAdmission, errAdmission = m.beginClientRequest(ctx, req.Payload, true)
	if errAdmission != nil {
		return cliproxyexecutor.Response{}, errAdmission
	}
	defer releaseAdmission()
	ctx = cliproxyexecutor.WithCodexStateSnapshot(coreusage.WithStreamDefault(ctx, false))
	ctx = contextWithGenerateMetadata(ctx, opts)
	ctx = m.withUsageMetadata(ctx, req, opts)
	ctx = cliproxyexecutor.WithResponseGuardRequest(m.WithRoutingPolicySnapshot(ctx))
	ctx = cliproxyexecutor.WithCodexQuotaObserver(ctx, nil)
	ctx, upstreamErrors := withUpstreamErrorHistory(ctx)
	var releaseProducer func()
	ctx, _, releaseProducer, err = m.beginResultPersistenceProducer(ctx)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	defer releaseProducer()
	opts = m.ensureExecutionDiagnostics(opts)
	ctx = cliproxyexecutor.WithRequestUsageOutcome(
		cliproxyexecutor.WithRequestExecutionDiagnostics(ctx, opts.ExecutionDiagnostics), opts.UsageOutcome)
	defer func() {
		err = upstreamErrors.preferred(err)
		if err != nil {
			err = finalizeErrorResponseSource(opts.Metadata, err)
		}
		m.recordExecutionResultMetrics(opts, err)
		if err != nil {
			opts.UsageOutcome.FinalizeExecutionFailure(err)
			return
		}
		opts.ExecutionDiagnostics.ClearFailure()
		opts.UsageOutcome.FinalizeSuccess()
	}()
	if usesRetiredGeminiCLIExecutionFormat(req, opts) || usesRetiredGeminiCLIProvider(providers) {
		return cliproxyexecutor.Response{}, retiredGeminiCLIAuthError()
	}
	normalized := m.normalizeProviders(providers)
	opts, err = m.copilotRequestOptions(ctx, normalized, req, opts)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	if len(normalized) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	var errPrepare error
	normalized, opts, errPrepare = m.prepareProviderRequests(ctx, normalized, req, opts, cliproxyexecutor.RequestOperationCount)
	if errPrepare != nil {
		return cliproxyexecutor.Response{}, errPrepare
	}
	strictSessionAffinity := m.strictSessionAffinityForRequest(ctx, req, opts)

	defaultRequestRetry, maxRetryCredentials, maxWait := m.retrySettings(ctx)
	requestRetry := m.maxRequestRetryForProviders(normalized, defaultRequestRetry)
	roundState := newRequestRoundState()

	var lastErr error
	for attempt := 0; ; {
		resp, errExec := m.executeMixedOnce(ctx, cliproxyexecutor.RequestOperationCount, normalized, req, opts, attempt, maxRetryCredentials, defaultRequestRetry, roundState)
		if errExec == nil {
			return resp, nil
		}
		if lastErr != nil && emptyCredentialRetryRound(roundState, errExec) {
			break
		}
		lastErr = errExec
		if cliproxyexecutor.SingleAttempt(ctx) || !requestBodyReplayable(ctx, opts) {
			break
		}
		if wait, shouldWait := cooldownWaitFromError(errExec, maxWait); shouldWait {
			if errWait := waitForCooldown(ctx, wait); errWait != nil {
				return cliproxyexecutor.Response{}, withInheritedErrorResponseSource(errWait, errExec)
			}
			if !requestBodyReplayable(ctx, opts) {
				break
			}
			continue
		}
		if strictSessionAffinity || !requestBodyReplayable(ctx, opts) || !shouldRetryRequestRound(errExec, m.requestNonRetryableErrorRules(ctx)) || attempt >= requestRetry {
			break
		}
		if wait, shouldWait := retryAfterWaitFromError(errExec, maxWait); shouldWait {
			if errWait := waitForCooldown(ctx, wait); errWait != nil {
				return cliproxyexecutor.Response{}, withInheritedErrorResponseSource(errWait, errExec)
			}
			if !requestBodyReplayable(ctx, opts) {
				break
			}
		}
		attempt++
		roundState = newRequestRoundState()
	}
	if lastErr != nil {
		return cliproxyexecutor.Response{}, finalAuthSelectionError(lastErr)
	}
	return cliproxyexecutor.Response{}, &Error{Code: "auth_not_found", Message: "no auth available"}
}

// ExecuteStream performs a streaming execution using the configured selector and executor.
// It supports multiple providers for the same model and round-robins the starting provider per model.
// Callers replaying a stream can pass its ExecutionDiagnostics.ForBootstrapRetry()
// in the next Options. A shared retry budget carries only the remaining count.
func (m *Manager) ExecuteStream(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (result *cliproxyexecutor.StreamResult, err error) {
	var releaseAdmission func()
	var errAdmission error
	ctx, releaseAdmission, errAdmission = m.beginClientRequest(ctx, req.Payload, true)
	if errAdmission != nil {
		return nil, errAdmission
	}
	defer func() {
		if err != nil || result == nil {
			releaseAdmission()
		}
	}()
	ctx = cliproxyexecutor.WithCodexStateSnapshot(coreusage.WithStreamDefault(ctx, true))
	ctx = contextWithGenerateMetadata(ctx, opts)
	ctx = m.withUsageMetadata(ctx, req, opts)
	ctx = cliproxyexecutor.WithResponseGuardRequest(m.WithRoutingPolicySnapshot(ctx))
	ctx = m.withCodexQuotaObservation(ctx)
	ctx, upstreamErrors := withUpstreamErrorHistory(ctx)
	var producer *resultPersistenceProducer
	var releaseProducer func()
	ctx, producer, releaseProducer, err = m.beginResultPersistenceProducer(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil || result == nil || producer == nil || !producer.claimed.Load() {
			releaseProducer()
		}
	}()
	opts = m.ensureExecutionDiagnostics(opts)
	var bootstrapFailure error
	ctx = cliproxyexecutor.WithRequestUsageOutcome(
		cliproxyexecutor.WithRequestExecutionDiagnostics(ctx, opts.ExecutionDiagnostics), opts.UsageOutcome)
	defer func() {
		err = videoRoute(opts).preferredError(ctx, upstreamErrors, err)
		if timeout := cliproxyexecutor.ImageRequestContextError(ctx, nil); timeout != nil {
			err = withInheritedErrorResponseSource(timeout, err)
		}
		if err != nil {
			err = finalizeErrorResponseSource(opts.Metadata, err)
		}
		m.recordExecutionResultMetrics(opts, err)
		if err != nil {
			opts.UsageOutcome.FinalizeExecutionFailure(err)
			return
		}
		if bootstrapFailure != nil {
			opts.UsageOutcome.FinalizeExecutionFailure(bootstrapFailure)
			return
		}
		// The producer may already have classified a failure whose report
		// is still pending. Successful publication clears it on completion.
		opts.UsageOutcome.AcceptStream()
	}()
	if usesRetiredGeminiCLIExecutionFormat(req, opts) || usesRetiredGeminiCLIProvider(providers) {
		return nil, retiredGeminiCLIAuthError()
	}
	normalized := m.normalizeProviders(providers)
	opts, err = m.copilotRequestOptions(ctx, normalized, req, opts)
	if err != nil {
		return nil, err
	}
	if len(normalized) == 0 {
		return nil, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	var errPrepare error
	normalized, opts, errPrepare = m.prepareProviderRequests(ctx, normalized, req, opts, cliproxyexecutor.RequestOperationStream)
	if errPrepare != nil {
		return nil, errPrepare
	}
	strictSessionAffinity := m.strictSessionAffinityForRequest(ctx, req, opts)

	defaultRequestRetry, maxRetryCredentials, maxWait := m.retrySettings(ctx)
	requestRetry := m.maxRequestRetryForProviders(normalized, defaultRequestRetry)
	roundState := newRequestRoundState()

	var lastErr error
	for attempt := 0; ; {
		result, errStream := m.executeStreamMixedOnce(ctx, normalized, req, opts, attempt, maxRetryCredentials, defaultRequestRetry, roundState)
		if errStream == nil {
			return result, nil
		}
		if videoRoute(opts).stopped(ctx, errStream) {
			return nil, errStream
		}
		if lastErr != nil && emptyCredentialRetryRound(roundState, errStream) {
			break
		}
		lastErr = errStream
		if cliproxyexecutor.SingleAttempt(ctx) || !requestBodyReplayable(ctx, opts) {
			break
		}
		if wait, shouldWait := cooldownWaitFromError(errStream, maxWait); shouldWait {
			if errWait := waitForCooldown(ctx, wait); errWait != nil {
				return nil, withInheritedErrorResponseSource(errWait, errStream)
			}
			if !requestBodyReplayable(ctx, opts) {
				break
			}
			continue
		}
		if strictSessionAffinity || !requestBodyReplayable(ctx, opts) || isResponsesCompactRequestFaultError(opts, errStream) || !shouldRetryRequestRound(errStream, m.requestNonRetryableErrorRules(ctx)) || attempt >= requestRetry {
			break
		}
		if wait, shouldWait := retryAfterWaitFromError(errStream, maxWait); shouldWait {
			if errWait := waitForCooldown(ctx, wait); errWait != nil {
				return nil, withInheritedErrorResponseSource(errWait, errStream)
			}
			if !requestBodyReplayable(ctx, opts) {
				break
			}
		}
		attempt++
		roundState = newRequestRoundState()
	}
	if lastErr != nil {
		if cliproxyexecutor.DownstreamWebsocket(ctx) {
			m.observeWebsocketFailure(ctx, normalized, req.Model, opts, roundState.lastErrAuthID, lastErr, strictSessionAffinity, roundState)
		}
		if !cliproxyexecutor.SingleAttempt(ctx) && requestBodyReplayable(ctx, opts) && !strictSessionAffinity && videoRoute(opts) == nil && shouldAttemptAntigravityCreditsFallback(m, lastErr, normalized) {
			if result, ok, errCredits := m.tryAntigravityCreditsExecuteStream(ctx, req, opts); ok {
				return result, nil
			} else if errCredits != nil {
				lastErr = errCredits
			}
		}
		var bootstrapErr *streamBootstrapError
		if errors.As(lastErr, &bootstrapErr) && bootstrapErr != nil {
			if source, ok := cliproxyexecutor.ErrorResponseSourceOf(lastErr); ok {
				publishErrorResponseSourceMetadata(opts.Metadata, source)
			}
			// The error-only stream has a nil return error but no accepted attempt.
			bootstrapFailure = bootstrapErr.cause
			return streamErrorResult(bootstrapErr.Headers(), bootstrapErr.cause), nil
		}
		return nil, finalAuthSelectionError(lastErr)
	}
	return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
}
