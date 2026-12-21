package auth

import (
	"context"
	"errors"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// The round retains only retry bookkeeping. Candidate lifetimes, transport
// overrides and selected metadata are local to one attempt.
type creditRound struct {
	model          string
	limit          int
	state          *requestRoundState
	lastPrepareErr error
}
type creditAttempt struct {
	routes modelResolver
	creditsCandidateEntry
	opts   cliproxyexecutor.Options
	models []string
}

// next performs identical selection, reservation, proxy resolution and
// refresh for streaming and unary attempts. A nil auth ends this round.
func (r *creditRound) next(ctx context.Context, m *Manager, opts cliproxyexecutor.Options) (context.Context, creditAttempt, error) {
	for {
		if !AntigravityCreditsAllowed(ctx) || ctx.Err() != nil || !requestBodyReplayable(ctx, opts) {
			return nil, creditAttempt{}, ctx.Err()
		}
		candidate, errPick := m.pickAntigravityCreditsCandidate(ctx, r.model, opts, r.state, r.limit)
		if candidate == nil {
			if r.lastPrepareErr != nil {
				return nil, creditAttempt{}, r.lastPrepareErr
			}
			return nil, creditAttempt{}, errPick
		}
		if !AntigravityCreditsAllowed(ctx) {
			return nil, creditAttempt{}, nil
		}
		c := *candidate
		commitImmediateAuthRequestReservation(c.executor, opts.AuthRequestSlot)
		r.state.tried[c.auth.ID] = struct{}{}
		r.state.markAttempted(c.auth)
		resolvedAuth, errProxy := m.ResolveProxyAuth(ctx, c.auth)
		if errProxy != nil {
			r.lastPrepareErr = withAuthErrorResponseSource(errProxy, c.auth, c.provider)
			continue
		}
		c.auth = resolvedAuth
		creditsCtx := WithAntigravityCredits(ctx)
		if rt := m.roundTripperFor(c.auth); rt != nil {
			creditsCtx = context.WithValue(creditsCtx, roundTripperContextKey{}, rt)
			creditsCtx = context.WithValue(creditsCtx, "cliproxy.roundtripper", rt)
		}
		creditsOpts := ensureRequestedModelMetadata(opts, r.model)
		preparedAuth, _, errPrepare := m.prepareRequestAuthWithUnauthorizedRefresh(creditsCtx, c.executor, c.auth)
		if errPrepare != nil {
			if errCtx := creditsCtx.Err(); errCtx != nil {
				return nil, creditAttempt{}, errCtx
			}
			if !isRuntimeAuthInstanceRetiredError(errPrepare) {
				errPrepare = m.reportProxyFailure(creditsCtx, c.auth, errPrepare)
				result := resultForAuth(c.auth, c.provider, r.model, false)
				result.Error = executionResultError(c.auth, errPrepare)
				result.RetryAfter = retryAfterFromError(errPrepare)
				if !skipAuthResultForError(errPrepare) {
					m.markExecutionResult(creditsCtx, result)
				}
				r.lastPrepareErr = withAuthErrorResponseSource(errPrepare, c.auth, c.provider)
			} else {
				r.state.forgetRetiredAttempt(c.auth)
			}
			continue
		}
		if !AntigravityCreditsAllowed(ctx) || !requestBodyReplayable(ctx, opts) {
			return nil, creditAttempt{}, ctx.Err()
		}
		carryRuntimeProxy(c.auth, preparedAuth)
		c.auth = preparedAuth
		publishSelectedAuthMetadata(creditsCtx, creditsOpts.Metadata, c.auth, c.provider)
		creditsOpts = withSelectedAuthInstanceMetadata(creditsOpts, c.auth)
		routes := m.modelResolver()
		models := routes.executionModelCandidates(c.auth, r.model)
		if len(models) == 0 {
			continue
		}
		return creditsCtx, creditAttempt{routes: routes, creditsCandidateEntry: c, opts: creditsOpts, models: models}, nil
	}
}

func (m *Manager) tryAntigravityCreditsExecute(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, bool, error) {
	if !requestBodyReplayable(ctx, opts) {
		return cliproxyexecutor.Response{}, false, nil
	}
	opts.AuthRequestSlot = newAuthRequestSlot(opts.ExecutionDiagnostics, opts.ExecutionMetrics)
	defer opts.AuthRequestSlot.AbandonReservation()
	routeModel := req.Model
	_, maxRetryCredentials, _ := m.retrySettings(ctx)
	round := creditRound{model: routeModel, limit: maxRetryCredentials, state: newRequestRoundState()}
	for {
		creditsCtx, c, stop := round.next(ctx, m, opts)
		if c.auth == nil {
			return cliproxyexecutor.Response{}, false, stop
		}
		routes, creditsOpts, models := c.routes, c.opts, c.models
		pooled := len(models) > 1
		for modelIndex, upstreamModel := range models {
			if !AntigravityCreditsAllowed(creditsCtx) || !requestBodyReplayable(creditsCtx, creditsOpts) {
				return cliproxyexecutor.Response{}, false, nil
			}
			if modelIndex > 0 {
				if errLimit := m.acquireAdditionalAuthRequest(c.auth, c.executor, creditsOpts.AuthRequestSlot); errLimit != nil {
					return cliproxyexecutor.Response{}, false, errLimit
				}
			}
			resultModel := routes.stateModelForExecution(c.auth, routeModel, upstreamModel, pooled)
			execReq := req
			execReq.Model = upstreamModel
			c.auth.bindExecutorOwner(c.executor)
			runtimeCtx, releaseExecution, active := c.auth.BeginRuntimeExecution(creditsCtx)
			if !active {
				break
			}
			round.lastPrepareErr = nil
			runtimeCtx = cliproxyexecutor.WithUpstreamAttemptSlot(runtimeCtx, creditsOpts.AuthRequestSlot)
			resp, errExec := executeProviderRequest(runtimeCtx, c.executor, c.auth, execReq, creditsOpts)
			retiredDuringExecution := releaseExecution()
			if !retiredDuringExecution {
				errExec = recordExecutionAttemptError(runtimeCtx, c.auth, c.provider, errExec)
			}
			if errExec == nil {
				if !retiredDuringExecution {
					m.markExecutionResult(creditsCtx, resultForAuth(c.auth, c.provider, resultModel, true))
				}
				m.rewriteClientResponseModel(creditsCtx, c.auth, creditsOpts, &resp, OAuthModelAliasResult{})
				return resp, true, nil
			}
			if retiredDuringExecution {
				break
			}
			errExec = m.reportProxyFailure(creditsCtx, c.auth, errExec)
			result := resultForAuth(c.auth, c.provider, resultModel, false)
			result.Error = executionResultError(c.auth, errExec)
			if se, ok := errors.AsType[cliproxyexecutor.StatusError](errExec); ok && se != nil {
				result.Error.HTTPStatus = se.StatusCode()
			}
			if ra := retryAfterFromError(errExec); ra != nil {
				result.RetryAfter = ra
			}
			m.markExecutionResult(creditsCtx, result)
			continue
		}
	}
}

func (m *Manager) tryAntigravityCreditsExecuteStream(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, bool, error) {
	if !requestBodyReplayable(ctx, opts) {
		return nil, false, nil
	}
	opts.AuthRequestSlot = newAuthRequestSlot(opts.ExecutionDiagnostics, opts.ExecutionMetrics)
	defer opts.AuthRequestSlot.AbandonReservation()
	routeModel := req.Model
	_, maxRetryCredentials, _ := m.retrySettings(ctx)
	round := creditRound{model: routeModel, limit: maxRetryCredentials, state: newRequestRoundState()}
	for {
		creditsCtx, c, stop := round.next(ctx, m, opts)
		if c.auth == nil {
			return nil, false, stop
		}
		routes, creditsOpts, models := c.routes, c.opts, c.models
		aliasResult := routes.resolveExecutionAliasResult(c.auth, effectiveExecutionRouteModel(routeModel, creditsOpts))
		c.auth.bindExecutorOwner(c.executor)
		runtimeCtx, releaseExecution, active := c.auth.BeginRuntimeExecution(creditsCtx)
		if !active {
			continue
		}
		round.lastPrepareErr = nil
		result, errStream := m.executeStreamWithModelPool(runtimeCtx, creditsCtx, c.executor, c.auth, []string{c.provider}, c.provider, req, creditsOpts, routeModel, models, len(models) > 1, aliasResult, releaseExecution, routes.snapshot)
		if errStream != nil {
			releaseExecution()
			continue
		}
		return result, true, nil
	}
}
