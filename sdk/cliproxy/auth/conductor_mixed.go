package auth

import (
	"context"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Execute and CountTokens share the model pool and retry policy. A stream has
// different ownership rules after bootstrap and uses executeStreamMixedOnce.
func (m *Manager) executeMixedOnce(ctx context.Context, operation core.RequestOperation, providers []string, req core.Request, opts core.Options, requestAttempt, maxRetryCredentials, defaultRequestRetry int, state *requestRoundState) (core.Response, error) {
	if len(providers) == 0 {
		return core.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	round := m.newCredentialRound(ctx, operation, providers, &req, &opts, requestAttempt, maxRetryCredentials, defaultRequestRetry, state)
	defer opts.AuthRequestSlot.AbandonReservation()
	defer core.RegisterRequestBodyReleaseCleanup(ctx, &req, &opts)()
	for {
		execCtx, c, err := round.next(ctx)
		if err != nil {
			return core.Response{}, err
		}
		resp, err, reselect := round.executeModels(ctx, execCtx, &c)
		if !reselect {
			return resp, err
		}
	}
}

func (r *credentialRound) stopUnary(ctx, execCtx context.Context, err error) bool {
	return core.SingleAttempt(execCtx) ||
		(r.operation != core.RequestOperationCount && isResponsesCompactRequestFaultError(*r.opts, err)) ||
		r.manager.isRequestInvalidError(err, ctx)
}

// The model pool is exhausted before reselecting another credential. A 401
// refresh retries the same resolved request at most once per credential.
func (r *credentialRound) executeModels(ctx, execCtx context.Context, c *mixedCredential) (response core.Response, failure error, reselect bool) {
	m, opts := r.manager, r.opts
	base := sanitizeDownstreamWebsocketFallbackRequest(execCtx, c.auth, *r.req)
	var lastErr error
models:
	for index, model := range c.models {
		if !requestBodyReplayable(execCtx, *opts) {
			break
		}
		if index > 0 {
			if err := m.acquireAdditionalAuthRequest(c.auth, c.executor, opts.AuthRequestSlot); err != nil {
				lastErr = err
				break
			}
		}
		resultModel := m.stateModelForExecution(c.auth, r.req.Model, model, c.pooled)
		req := base
		req.Model = model
		req = attachResolvedAPIKeyModelInfo(c.routing, req, c.auth, effectiveExecutionRouteModel(r.req.Model, *opts), model)
		var action internalconfig.RequestScopedErrorAction
		var matched bool
		for replay := false; ; replay = true {
			if replay {
				if err := m.acquireAdditionalAuthRequest(c.auth, c.executor, opts.AuthRequestSlot); err != nil {
					lastErr = err
					break models
				}
			}
			runtimeCtx, attempt, errBegin := r.beginAttempt(execCtx, c, &req, replay)
			if errBegin != nil {
				return core.Response{}, c.source(errBegin), false
			}
			if attempt.release == nil {
				if replay {
					lastErr = nil
				}
				break models
			}
			resp, err, retired := r.callUnary(runtimeCtx, c, req, attempt.release)
			attempt.untrack()
			if r.video.stopped(execCtx, err) {
				return core.Response{}, c.source(err), false
			}
			if err == nil {
				r.completeUnary(ctx, execCtx, c, resultModel, &resp, retired)
				return resp, nil, false
			}
			if retired {
				if !replay && core.SingleAttempt(execCtx) {
					return core.Response{}, c.source(err), false
				}
				if waitErr := r.releaseRetired(execCtx, c.auth); waitErr != nil {
					return core.Response{}, c.source(waitErr), false
				}
				lastErr = nil
				break models
			}
			if cancelled := execCtx.Err(); cancelled != nil {
				return core.Response{}, c.source(cancelled), false
			}
			if !replay {
				if r.operation != core.RequestOperationCount && core.IsImageExecutionCapacityError(err) {
					r.state.blockProvider(c.provider)
					lastErr = err
					break models
				}
				action, matched = m.matchRequestScopedErrorAction(execCtx, c.auth, *opts, err)
				if !matched {
					var decision replayDecision
					decision, err = r.prepareReplay(execCtx, c, err)
					switch decision {
					case replayReady:
						continue
					case replayStopped:
						return core.Response{}, err, false
					}
				}
			}
			err = m.reportProxyFailure(execCtx, c.auth, err)
			if terminal := r.recordUnaryFailure(execCtx, c, resultModel, err, action, matched); terminal != nil {
				return core.Response{}, terminal, false
			}
			triggerChatGPTWebUnauthorizedRequestRefresh(err)
			if r.stopUnary(ctx, execCtx, err) {
				return core.Response{}, c.source(err), false
			}
			lastErr = err
			if core.IsResponseGuardError(err) || isChatGPTWebUnauthorizedRequestError(err) {
				break models
			}
			if !requestBodyReplayable(execCtx, *opts) {
				return core.Response{}, c.source(err), false
			}
			continue models
		}
	}
	if lastErr != nil {
		if r.stopUnary(ctx, execCtx, lastErr) || r.strict {
			return core.Response{}, c.source(lastErr), false
		}
		r.state.setLastError(c.auth, lastErr)
		if !requestBodyReplayable(ctx, *opts) {
			return core.Response{}, c.source(lastErr), false
		}
	}
	return core.Response{}, nil, true
}

func (r *credentialRound) callUnary(ctx context.Context, c *mixedCredential, req core.Request, release func() bool) (core.Response, error, bool) {
	opts := r.opts
	ctx = core.WithUpstreamAttemptSlot(ctx, opts.AuthRequestSlot)
	var resp core.Response
	var err error
	if r.operation == core.RequestOperationCount {
		captureCtx, capture := requestcapture.WithAttempt(ctx, c.auth.Index, c.auth.Provider, req.Model)
		ctx = captureCtx
		resp, err = c.executor.CountTokens(ctx, c.auth, req, *opts)
		capture.End(err)
		opts.AuthRequestSlot.FinishReservation()()
	} else {
		*opts = r.manager.withResponseGuardAttempt(ctx, c.auth, req, *opts)
		ctx = core.WithResponseGuardAttempt(ctx, opts.ResponseGuard)
		resp, err = executeProviderRequest(ctx, c.executor, c.auth, req, *opts)
	}
	retired := release()
	if !retired {
		err = recordExecutionAttemptError(ctx, c.auth, c.provider, err)
	}
	return resp, err, retired
}

func (r *credentialRound) completeUnary(ctx, execCtx context.Context, c *mixedCredential, model string, resp *core.Response, retired bool) {
	if !retired {
		if r.operation == core.RequestOperationCount {
			r.manager.markExecutionResult(execCtx, resultForAuth(c.auth, c.provider, model, true))
		} else {
			r.manager.markExecutionResult(execCtx, successfulExecutionResultForAuth(c.auth, c.provider, model, *r.opts))
		}
		r.manager.bindSessionAffinity(ctx, r.providers, r.req.Model, *r.opts, c.auth)
	}
	if r.operation != core.RequestOperationCount {
		r.manager.rewriteClientResponseModel(execCtx, c.auth, *r.opts, resp, c.alias)
	}
}
