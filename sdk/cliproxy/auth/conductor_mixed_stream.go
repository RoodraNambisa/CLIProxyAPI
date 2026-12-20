package auth

import (
	"context"
	"errors"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/sjson"
)

func (m *Manager) executeStreamMixedOnce(ctx context.Context, providers []string, req core.Request, opts core.Options, requestAttempt int, maxRetryCredentials int, defaultRequestRetry int, roundState *requestRoundState) (*core.StreamResult, error) {
	if len(providers) == 0 {
		return nil, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	round := m.newCredentialRound(ctx, core.RequestOperationStream, providers, &req, &opts, requestAttempt, maxRetryCredentials, defaultRequestRetry, roundState)
	defer opts.AuthRequestSlot.AbandonReservation()
	defer core.RegisterRequestBodyReleaseCleanup(ctx, &req, &opts)()
	for {
		execCtx, c, err := round.next(ctx)
		if err != nil {
			return nil, err
		}
		stream, err, reselect := round.openStream(ctx, execCtx, &c)
		if !reselect {
			return stream, err
		}
	}
}

// A successful bootstrap transfers release to the stream owner. A bootstrap
// failure must release the runtime before refreshing or selecting another auth.
func (r *credentialRound) openStream(ctx, execCtx context.Context, c *mixedCredential) (stream *core.StreamResult, failure error, reselect bool) {
	m, opts := r.manager, r.opts
	req := sanitizeDownstreamWebsocketFallbackRequest(execCtx, c.auth, *r.req)
	for replay := false; ; replay = true {
		if replay {
			if err := m.acquireAdditionalAuthRequest(c.auth, c.executor, opts.AuthRequestSlot); err != nil {
				return r.streamFailure(ctx, execCtx, c, err, false)
			}
		}
		runtimeCtx, attempt, errBegin := r.beginAttempt(execCtx, c, &req, replay)
		if errBegin != nil {
			return nil, c.source(errBegin), false
		}
		if attempt.release == nil {
			return nil, nil, true
		}
		result, err := m.executeStreamWithModelPool(runtimeCtx, execCtx, c.executor, c.auth, r.providers, c.provider, req, *opts, r.req.Model, c.models, c.pooled, c.alias, attempt.release, c.routing)
		attempt.untrack()
		if err == nil {
			return result, nil, false
		}
		retired := attempt.release()
		if r.video.stopped(execCtx, err) || core.SingleAttempt(execCtx) {
			return nil, c.source(err), false
		}
		if retired {
			if waitErr := r.releaseRetired(execCtx, c.auth); waitErr != nil {
				return nil, c.source(waitErr), false
			}
			return nil, nil, true
		}
		if cancelled := execCtx.Err(); cancelled != nil {
			return nil, c.source(cancelled), false
		}
		if !replay && core.IsImageExecutionCapacityError(err) {
			r.state.blockProvider(c.provider)
			r.state.setLastError(c.auth, err)
			if r.strict || !requestBodyReplayable(execCtx, *opts) {
				return nil, c.source(err), false
			}
			return nil, nil, true
		}
		report := deferUnauthorizedStreamResult(c.auth, err)
		if !replay {
			var decision replayDecision
			decision, err = r.prepareReplay(execCtx, c, err)
			switch decision {
			case replayReady:
				continue
			case replayStopped:
				return nil, err, false
			case replayFailed:
				report = true
			}
		}
		return r.streamFailure(ctx, execCtx, c, err, report)
	}
}

func (r *credentialRound) streamFailure(ctx, execCtx context.Context, c *mixedCredential, err error, report bool) (*core.StreamResult, error, bool) {
	if report && !skipAuthResultForError(err) {
		model := r.manager.stateModelForExecution(c.auth, r.req.Model, c.models[0], c.pooled)
		result := resultForAuth(c.auth, c.provider, executionResultModelForError(model, err), false)
		result.Error = executionResultError(c.auth, err)
		result.Error.Code = executionResultErrorCode(err)
		if status, ok := errors.AsType[core.StatusError](err); ok && status != nil {
			result.Error.HTTPStatus = status.StatusCode()
		}
		result.RetryAfter = retryAfterFromError(err)
		r.manager.markExecutionResult(execCtx, result, *r.opts)
	}
	triggerChatGPTWebUnauthorizedRequestRefresh(err)
	if core.SingleAttempt(ctx) || isResponsesCompactRequestFaultError(*r.opts, err) || r.manager.isRequestInvalidError(err, ctx) || r.strict {
		return nil, c.source(err), false
	}
	r.state.setLastError(c.auth, err)
	if !requestBodyReplayable(execCtx, *r.opts) {
		return nil, c.source(err), false
	}
	return nil, nil, true
}

func sanitizeDownstreamWebsocketFallbackRequest(ctx context.Context, auth *Auth, req core.Request) core.Request {
	if !core.DownstreamWebsocket(ctx) || authWebsocketsEnabled(auth) || len(req.Payload) == 0 {
		return req
	}
	updated, errDelete := sjson.DeleteBytes(req.Payload, "generate")
	if errDelete != nil {
		return req
	}
	req.Payload = updated
	return req
}
