package auth

import (
	"context"
	"maps"
	"net/http"
	"strings"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// WebsocketRouteReady checks the previous owner's live model state, including
// aliases. Normal selection still enforces access, capacity and routing policy.
func (m *Manager) WebsocketRouteReady(a *Auth, model string) bool {
	if m == nil || a == nil || strings.TrimSpace(model) == "" || m.models == nil {
		return false
	}
	routes := m.modelResolver()
	selected := routes.selectionModelForAuth(a, model)
	if !supportsModelKeys(m.models, a.ID, canonicalModelKey(model), canonicalModelKey(selected)) {
		return false
	}
	blocked, _, _ := isAuthBlockedForModel(a, canonicalModelKey(selected), time.Now())
	return !blocked && m.models.ClientModelAvailable(a.ID, selected) &&
		m.modelRoutes.Load() == routes.snapshot && m.readCredentials().scheduledCandidateCurrent(a)
}

// A full response.create may reuse the connection, but the old credential
// must not become a caller-supplied constraint on a retry. Use the same round,
// tried set, capacity accounting and usage owner as ordinary stream selection.
func (m *Manager) pickStreamCredential(ctx context.Context, providers []string, model string, req core.Request, opts core.Options, state *requestRoundState, allowed func(*Auth) bool, strict bool) (*Auth, ProviderExecutor, string, error) {
	turn := core.WebsocketTurnFromContext(ctx)
	if turn != nil && turn.PreferredAuthID != "" && !turn.Steering && !core.RequiredUpstreamWebsocket(ctx) &&
		pinnedAuthIDFromMetadata(opts.Metadata) == "" && authenticatedModelTarget(ctx, opts) == "" {
		id := turn.PreferredAuthID
		_, tried := state.tried[id]
		if !tried {
			preferred := opts
			preferred.Metadata = maps.Clone(opts.Metadata)
			preferred.Metadata[core.PinnedAuthMetadataKey] = id
			a, exec, provider, err := m.pickNextMixedWithImageToolFallback(ctx, providers, model, req, preferred, state.tried, allowed)
			if err == nil || strict || ctx.Err() != nil || core.SingleAttempt(ctx) {
				return a, exec, provider, err
			}
		} else if state.lastErr != nil {
			// Only switch for credential and capacity failures. The manager has
			// already applied request-specific and non-retryable error rules.
			switch statusCodeFromError(state.lastErr) {
			case http.StatusUnauthorized, http.StatusForbidden, http.StatusPaymentRequired, http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable:
			default:
				return nil, nil, "", state.lastErr
			}
		}
	}
	return m.pickNextMixedWithImageToolFallback(ctx, providers, model, req, opts, state.tried, allowed)
}

// Preview a fresh replay without picking, reserving, rotating an alias pool
// or creating a model shard. The failed owner can contribute a deadline only.
func (m *Manager) websocketRecoveryPool(ctx context.Context, providers []string, model string, opts core.Options, failedID string, rounds ...*requestRoundState) (bool, time.Time) {
	if m == nil || m.scheduler == nil || ctx == nil || ctx.Err() != nil {
		return false, time.Time{}
	}
	epoch := m.routingEpoch.Load()
	policy := m.selectionPolicy(ctx)
	if policy == nil || epoch&1 != 0 || m.routingPublications.Load() != 0 {
		return false, time.Time{}
	}
	ctx = withClientKeyPrioritySnapshot(ctx, policy)
	providers = normalizeProviderKeys(providers)
	routes := m.modelResolver()
	version := m.executors.version()
	p := recoveryPreview{
		previewScope: &previewScope{
			RoutingPreview: &RoutingPreview{AsOf: time.Now()},
			previewInputs:  m.previewInputs(ctx, routes),
			ctx:            ctx, cfg: m.currentConfig(), policy: policy,
		},
		sources:   m.scheduler.recoverySources(providers),
		providers: version,
	}
	ready, next := p.evaluateReplay(providers, model, opts, failedID, rounds...)
	// Independently published SDK aliases and executor removals do not advance
	// the configuration epoch. Never advertise a result from a superseded view.
	if ctx.Err() != nil || m.routingEpoch.Load() != epoch || m.routingPublications.Load() != 0 ||
		m.modelRoutes.Load() != routes.snapshot || m.executors.published.Load() != version {
		return false, time.Time{}
	}
	return ready, next
}

func (m *Manager) observeWebsocketFailure(ctx context.Context, providers []string, model string, opts core.Options, failedID string, err error, strict bool, rounds ...*requestRoundState) {
	turn := core.WebsocketTurnFromContext(ctx)
	if turn == nil {
		return
	}
	// Bootstrap retries share the turn. A previous verdict must not leak
	// into a local admission failure or a restricted attempt.
	turn.Recovery.Store(nil)
	if ctx.Err() != nil || !turn.AllowRecovery || turn.Steering || strict || core.SingleAttempt(ctx) || authenticatedModelTarget(ctx, opts) != "" ||
		videoRoute(opts) != nil || queueCapacityBlock(err) != nil || m.isRequestInvalidError(err, ctx) {
		return
	}
	switch statusCodeFromError(err) {
	case http.StatusTooManyRequests:
		if turn.Transfer != "incremental" {
			return
		}
	case http.StatusBadGateway, http.StatusServiceUnavailable:
	default:
		return
	}
	failedID = strings.TrimSpace(failedID)
	pin := pinnedAuthIDFromMetadata(opts.Metadata)
	if failedID == "" {
		failedID = pin
		if failedID == "" && turn.Transfer == "incremental" {
			failedID = turn.PreviousAuthID
		}
	}
	if failedID == "" || (pin != "" && pin != failedID) ||
		(turn.Transfer == "incremental" && turn.PreviousAuthID != "" && turn.PreviousAuthID != failedID) {
		return
	}
	ready, next := m.websocketRecoveryPool(ctx, providers, model, opts, failedID, rounds...)
	if ctx.Err() == nil {
		turn.Recovery.Store(&core.WebsocketRecovery{Alternative: ready, RetryAt: next})
	}
}
