package auth

import (
	"context"
	"errors"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// effectiveCredentialRequestRetry preserves the local negative-as-zero contract.
func effectiveCredentialRequestRetry(auth *Auth, defaultRetry int) int {
	if override, ok := auth.RequestRetryOverride(); ok {
		return max(0, override)
	}
	return max(0, defaultRetry)
}

// requestRoundPickAllowed filters before scheduling or reserving capacity. The
// global default belongs to the logical request; each candidate is the current
// credential snapshot, including edits and runtime-instance retirement.
func (m *Manager) requestRoundPickAllowed(ctx context.Context, state *requestRoundState, maxCredentials, round, defaultRetry int) func(*Auth) bool {
	allowed := m.roundPickAllowed(state, maxCredentials, ctx)
	return func(auth *Auth) bool {
		return allowed(auth) && (round <= 0 || round <= effectiveCredentialRequestRetry(auth, defaultRetry))
	}
}

// An aggregate budget can outlive the candidates eligible for this request.
// Do not replace the previous failure or spin through empty remaining rounds.
func emptyCredentialRetryRound(state *requestRoundState, err error) bool {
	if state == nil || len(state.tried) != 0 || len(state.attempted) != 0 {
		return false
	}
	var authErr *Error
	return errors.As(err, &authErr) && authErr != nil && (authErr.Code == "auth_not_found" || authErr.Code == "auth_unavailable")
}

// requestRounds is scoped to one logical request. It holds the retry policy
// and the current round, but never retains the original request bytes.
type requestRounds struct {
	manager                             *Manager
	providers                           []string
	operation                           core.RequestOperation
	strict                              bool
	defaultRetry, maxCredentials, limit int
	maxWait                             time.Duration
	attempt                             int
	state                               *requestRoundState
	lastErr                             error
}

func (m *Manager) requestRounds(ctx context.Context, providers []string, req core.Request, opts core.Options, op core.RequestOperation) requestRounds {
	strict := m.strictSessionAffinityForRequest(ctx, req, opts)
	defaultRetry, maxCredentials, maxWait := m.retrySettings(ctx)
	return requestRounds{
		manager: m, providers: providers, operation: op, strict: strict,
		defaultRetry: defaultRetry, maxCredentials: maxCredentials, maxWait: maxWait,
		limit: m.maxRequestRetryForProviders(providers, defaultRetry), state: newRequestRoundState(),
	}
}

// A terminal error bypasses provider fallbacks. Exhaustion instead leaves
// lastErr for the entry point to finalize (including WS bootstrap errors).
func (r *requestRounds) afterFailure(ctx context.Context, opts core.Options, err error) (retry bool, terminal error) {
	if r.operation != core.RequestOperationCount && videoRoute(opts).stopped(ctx, err) {
		return false, err
	}
	if r.lastErr != nil && emptyCredentialRetryRound(r.state, err) {
		return false, nil
	}
	r.lastErr = err
	if core.SingleAttempt(ctx) || !requestBodyReplayable(ctx, opts) {
		return false, nil
	}

	// Availability waits resume the same round, keeping the tried set intact.
	if wait, ok := cooldownWaitFromError(err, r.maxWait); ok {
		if waitErr := waitForCooldown(ctx, wait); waitErr != nil {
			return false, withInheritedErrorResponseSource(waitErr, err)
		}
		return requestBodyReplayable(ctx, opts), nil
	}
	if r.strict || !requestBodyReplayable(ctx, opts) ||
		(r.operation != core.RequestOperationCount && isResponsesCompactRequestFaultError(opts, err)) ||
		!shouldRetryRequestRound(err, r.manager.requestNonRetryableErrorRules(ctx)) || r.attempt >= r.limit {
		return false, nil
	}
	if wait, ok := retryAfterWaitFromError(err, r.maxWait); ok {
		if waitErr := waitForCooldown(ctx, wait); waitErr != nil {
			return false, withInheritedErrorResponseSource(waitErr, err)
		}
		if !requestBodyReplayable(ctx, opts) {
			return false, nil
		}
	}
	r.attempt++
	r.state = newRequestRoundState()
	return true, nil
}

func (r *requestRounds) allowCreditsFallback(ctx context.Context, opts core.Options) bool {
	return !core.SingleAttempt(ctx) && requestBodyReplayable(ctx, opts) && !r.strict && videoRoute(opts) == nil && shouldAttemptAntigravityCreditsFallback(r.manager, r.lastErr, r.providers)
}
