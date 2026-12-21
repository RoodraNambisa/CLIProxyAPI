package auth

import (
	"context"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// A round owns credential selection and reservation. The request and options
// point at the caller's round-local copies so release never leaves another
// copy of the original body in the selector.
type credentialRound struct {
	manager   *Manager
	operation core.RequestOperation
	providers []string
	req       *core.Request
	opts      *core.Options
	state     *requestRoundState
	attempt   int
	strict    bool
	video     *codexVideoRoute
	allowed   func(*Auth) bool
}

// A credential and its model routing snapshot travel together through a
// refresh. Only the credential itself may change before replay.
type mixedCredential struct {
	auth      *Auth
	provider  string
	executor  ProviderExecutor
	models    []string
	pooled    bool
	alias     OAuthModelAliasResult
	routing   *modelRoutingSnapshot
	refreshed bool
}

func (c *mixedCredential) source(err error) error {
	return withAuthErrorResponseSource(err, c.auth, c.provider)
}

func (c *mixedCredential) adopt(auth *Auth, opts *core.Options) {
	carryRuntimeProxy(c.auth, auth)
	c.auth = auth
	publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, c.provider))
	*opts = withSelectedAuthInstanceMetadata(*opts, auth)
}

func (m *Manager) newCredentialRound(ctx context.Context, plan *requestRounds, req *core.Request, opts *core.Options) credentialRound {
	op, providers, attempt, state := plan.operation, plan.providers, plan.attempt, plan.state
	*opts = ensureRequestedModelMetadata(*opts, req.Model)
	*opts = setSelectionAttemptMetadata(*opts, attempt)
	var video *codexVideoRoute
	if op != core.RequestOperationCount {
		*opts = withImageGenerationResultState(*req, *opts)
		video = videoRoute(*opts)
	}
	opts.AuthRequestSlot = newAuthRequestSlot(opts.ExecutionDiagnostics, opts.ExecutionMetrics)
	strict := m.strictSessionAffinityForRequest(ctx, *req, *opts)
	allowed := m.requestRoundPickAllowed(ctx, state, plan.maxCredentials, attempt, plan.defaultRetry)
	return credentialRound{
		manager: m, operation: op, providers: providers, req: req, opts: opts, state: state,
		attempt: attempt, strict: strict, video: video, allowed: video.filter(m, allowed),
	}
}

func (r *credentialRound) pick(ctx context.Context) (*Auth, ProviderExecutor, string, error) {
	m, req, opts := r.manager, r.req, r.opts
	if r.operation == core.RequestOperationCount {
		*opts = m.withSessionAffinityResultSnapshot(ctx, r.providers, req.Model, *opts, req.Payload)
		return m.pickNextMixed(ctx, r.providers, req.Model, *opts, r.state.tried, r.allowed)
	}
	core.AddResponseGuardExclusions(ctx, r.state.tried)
	start := time.Now()
	before := opts.AuthRequestSlot.ReservationDurationNanos()
	*opts = m.withSessionAffinityResultSnapshot(ctx, r.providers, req.Model, *opts, req.Payload)
	var auth *Auth
	var executor ProviderExecutor
	var provider string
	var err error
	if r.operation == core.RequestOperationStream {
		auth, executor, provider, err = m.pickStreamCredential(ctx, r.providers, req.Model, *req, *opts, r.state, r.allowed, r.strict)
	} else {
		auth, executor, provider, err = m.pickNextMixedWithImageToolFallback(ctx, r.providers, req.Model, *req, *opts, r.state.tried, r.allowed)
	}
	observeImageRequestSelectionPhases(opts.Metadata, opts.AuthRequestSlot, start, before)
	return auth, executor, provider, err
}

func (r *credentialRound) selectionError(err error) error {
	if chatGPTWebImageQuotaRefreshPendingError(err) {
		return err
	}
	if _, blocked := availabilityBlockerResetIn(err); blocked {
		return r.manager.preferEarlierRoundAvailabilityError(err, r.state)
	}
	if r.state.lastErr != nil {
		return r.state.lastErr
	}
	return r.video.selectionError(err, r.attempt)
}

func (r *credentialRound) releaseRetired(ctx context.Context, auth *Auth) error {
	releaseRetiredAuthRequestSlot(*r.opts)
	r.state.forgetRetiredAttempt(auth)
	return waitForRetiredAuthInstanceCleanup(ctx, auth)
}

// next skips unexecutable candidates inside this round. Only a fully prepared
// credential with a non-empty model pool may reach a transport.
func (r *credentialRound) next(ctx context.Context) (context.Context, mixedCredential, error) {
	m, opts, model := r.manager, r.opts, r.req.Model
	for {
		if !requestBodyReplayable(ctx, *opts) {
			if r.state.lastErr != nil {
				return nil, mixedCredential{}, r.state.lastErr
			}
			return nil, mixedCredential{}, releasedMixedRequest()
		}
		auth, executor, provider, err := r.pick(ctx)
		if err != nil {
			return nil, mixedCredential{}, r.selectionError(err)
		}
		if !r.video.canExecute(m, auth, provider, executor) {
			return nil, mixedCredential{}, invalidVideoRequest()
		}
		catalog := captureCodexCatalog(m.models, auth)
		commitImmediateAuthRequestReservation(executor, opts.AuthRequestSlot)
		r.state.tried[auth.ID] = struct{}{}
		resolved, errProxy := m.ResolveProxyAuth(ctx, auth)
		if errProxy != nil {
			r.state.markAttempted(auth)
			if r.strict {
				return nil, mixedCredential{}, withAuthErrorResponseSource(errProxy, auth, provider)
			}
			r.state.setLastError(auth, errProxy)
			continue
		}
		candidate := mixedCredential{auth: resolved, executor: executor, provider: provider}
		execCtx := r.executionContext(ctx, &candidate)
		prepared, refreshed, errPrepare := m.prepareRequestAuthWithUnauthorizedRefresh(execCtx, executor, resolved, *opts)
		if errPrepare != nil {
			if failure, stop := r.prepareFailure(ctx, execCtx, &candidate, errPrepare); stop {
				return nil, mixedCredential{}, candidate.source(failure)
			}
			continue
		}
		if !r.video.canExecute(m, prepared, provider, executor) {
			return nil, mixedCredential{}, invalidVideoRequest()
		}
		candidate.adopt(prepared, opts)
		candidate.refreshed = refreshed
		candidate.models, candidate.pooled, candidate.alias, candidate.routing = m.modelResolver().preparedExecutionModelsWithAlias(prepared, model, *opts)
		candidate.routing = candidate.routing.withCodexCatalog(catalog)
		if len(candidate.models) > 0 {
			return execCtx, candidate, nil
		}
		if r.strict {
			return nil, mixedCredential{}, candidate.source(newStrictSessionAffinityError("session bound auth has no executable models"))
		}
	}
}

func (r *credentialRound) executionContext(ctx context.Context, c *mixedCredential) context.Context {
	debugLogAuthSelection(logEntryWithRequestID(ctx), c.auth, c.provider, r.req.Model)
	publishSelectedAuthMetadata(ctx, r.opts.Metadata, c.auth, c.provider)
	*r.opts = withSelectedAuthInstanceMetadata(*r.opts, c.auth)
	if rt := r.manager.roundTripperFor(c.auth); rt != nil {
		ctx = context.WithValue(ctx, roundTripperContextKey{}, rt)
		ctx = context.WithValue(ctx, "cliproxy.roundtripper", rt)
	}
	return ctx
}

func releasedMixedRequest() error {
	return &Error{Code: "request_body_released", Message: "request body released; retry disabled"}
}

// A failed refresh replaces the upstream error for reporting. A stopped
// request must return immediately, without changing credential health.
type replayDecision uint8

const (
	replayUnchanged replayDecision = iota
	replayReady
	replayFailed
	replayStopped
)

func (r *credentialRound) prepareReplay(ctx context.Context, c *mixedCredential, cause error) (replayDecision, error) {
	if !requestBodyReplayable(ctx, *r.opts) {
		return replayUnchanged, cause
	}
	auth, attempted, err := r.manager.tryRefreshAfterUnauthorized(ctx, c.executor, c.auth, cause, c.refreshed)
	c.refreshed = c.refreshed || attempted
	if err != nil {
		if r.video.stopped(ctx, err) {
			return replayStopped, c.source(err)
		}
		if cancelled := ctx.Err(); cancelled != nil {
			return replayStopped, c.source(cancelled)
		}
		return replayFailed, err
	}
	if !attempted {
		return replayUnchanged, cause
	}
	// Refresh can outlive a request-body release or a client cancellation.
	// Never spend a fresh reservation on a request we cannot replay.
	if cancelled := ctx.Err(); cancelled != nil {
		return replayStopped, c.source(cancelled)
	}
	if !requestBodyReplayable(ctx, *r.opts) {
		return replayStopped, c.source(cause)
	}
	if !r.video.canExecute(r.manager, auth, c.provider, c.executor) {
		return replayStopped, invalidVideoRequest()
	}
	c.adopt(auth, r.opts)
	c.auth.bindExecutorOwner(c.executor)
	return replayReady, nil
}

// untrack ends when the executor returns. release ends then for unary calls
// and failed bootstraps, but belongs to the stream after a successful start.
type credentialAttempt struct {
	untrack func()
	release func() bool
}

// A nil release and nil error mean the instance retired during selection.
// The caller must reselect without charging that instance another attempt.
func (r *credentialRound) beginAttempt(ctx context.Context, c *mixedCredential, req *core.Request, replay bool) (context.Context, credentialAttempt, error) {
	untrack := core.RegisterRequestBodyReleaseCleanup(ctx, req, r.opts)
	if !requestBodyReplayable(ctx, *r.opts) {
		untrack()
		return nil, credentialAttempt{}, releasedMixedRequest()
	}
	if !replay {
		c.auth.bindExecutorOwner(c.executor)
	}
	runtimeCtx, release, active := c.auth.BeginRuntimeExecution(ctx)
	if !active {
		untrack()
		return nil, credentialAttempt{}, r.releaseRetired(ctx, c.auth)
	}
	if !replay {
		r.state.markAttempted(c.auth)
	}
	return runtimeCtx, credentialAttempt{untrack: untrack, release: release}, nil
}
