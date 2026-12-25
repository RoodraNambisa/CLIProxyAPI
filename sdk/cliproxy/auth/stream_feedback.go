package auth

import (
	"context"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// A stream commits one provider attempt. Keep selection, error policy and
// session feedback out of chunk delivery. The attempt context may be retired
// before feedback finishes on the caller's result context.
type streamAttempt struct {
	bodies                            *streamBodies
	ctx                               context.Context
	resultCtx                         context.Context
	auth                              *Auth
	affinityProviders                 []string
	provider, routeModel, resultModel string
	opts                              core.Options
}

type streamFeedback interface {
	recordStreamSuccess(*streamAttempt)
	recordStreamFailure(*streamAttempt, error) error
}

func (m *Manager) recordStreamSuccess(a *streamAttempt) {
	m.markExecutionResult(a.resultCtx, successfulExecutionResultForAuth(a.auth, a.provider, a.resultModel, a.opts))
	m.bindSessionAffinity(a.resultCtx, a.affinityProviders, a.routeModel, a.opts, a.auth)
}

func (m *Manager) recordStreamFailure(a *streamAttempt, err error) error {
	requestcapture.StreamFailed(a.ctx, err)
	if runtimeAuthInstanceRetiredContext(a.ctx) {
		err = runtimeAuthInstanceRetiredError()
	} else {
		err = m.reportProxyFailure(a.resultCtx, a.auth, err)
		err = recordExecutionAttemptError(a.ctx, a.auth, a.provider, err)
		if strings.EqualFold(strings.TrimSpace(a.provider), "chatgpt-web") && isChatGPTWebAuthenticationRecoveryError(err) {
			err = m.wrapChatGPTWebUnauthorizedRequestError(a.resultCtx, a.auth, err)
			triggerChatGPTWebUnauthorizedRequestRefresh(err)
		}
	}
	model := executionResultModelForError(a.resultModel, err)
	m.projectFailedImageGenerationQuota(a.resultCtx, a.auth, a.provider, model, a.opts)
	if runtimeAuthInstanceRetiredContext(a.ctx) || videoRoute(a.opts).stopped(a.ctx, err) || skipAuthResultForError(err) {
		return err
	}
	result := resultForAuth(a.auth, a.provider, model, false)
	result.Error = streamFeedbackError(err)
	result.RetryAfter = retryAfterFromError(err)
	result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(a.opts, err)
	action, matched := m.matchRequestScopedErrorAction(a.ctx, a.auth, a.opts, err)
	applyRequestScopedActionToResult(action, matched, &result)
	m.markExecutionResult(a.resultCtx, result, a.opts)
	err = wrapRequestScopedAction(err, action, matched)
	if core.DownstreamWebsocket(a.ctx) {
		strict := m.strictSessionAffinityForRequest(a.ctx, core.Request{Model: a.routeModel}, a.opts)
		m.observeWebsocketFailure(a.ctx, a.affinityProviders, a.routeModel, a.opts, a.auth.ID, err, strict)
	}
	return err
}

func (m *Manager) streamRewriter(a *streamAttempt, alias OAuthModelAliasResult) *StreamRewriter {
	if policy := m.responseModelRewriteOptions(a.ctx, a.auth, a.opts, true); policy != nil {
		return NewStreamRewriter(*policy)
	}
	if core.SingleAttempt(a.ctx) || !alias.ForceMapping || strings.TrimSpace(alias.OriginalAlias) == "" {
		return nil
	}
	guard := a.opts.ResponseGuard
	return NewStreamRewriter(StreamRewriteOptions{RewriteModel: alias.OriginalAlias, OnRewrite: func(string) {
		guard.SetClientModel(alias.OriginalAlias, false, 0)
	}})
}
