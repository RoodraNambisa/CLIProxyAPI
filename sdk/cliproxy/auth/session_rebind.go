package auth

import (
	"context"
	"maps"
	"strings"
	"sync/atomic"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const rebindGuardKey = "__session_rebind_guard"

// One guard spans all credential and model attempts, including stream bootstrap.
// A borrowed credential's result cannot change the original credential's verdict.
type sessionRebindGuard struct {
	original           string
	never, explicitPin bool
	transient          atomic.Bool
}

func requestRebindGuard(opts core.Options) *sessionRebindGuard {
	guard, _ := opts.Metadata[rebindGuardKey].(*sessionRebindGuard)
	return guard
}

func (g *sessionRebindGuard) keepOriginal(selected string) bool {
	return selected != g.original && (g.never || g.explicitPin || g.transient.Load())
}

func (g *sessionRebindGuard) observe(result executionResult) {
	if result.AuthID == g.original && !result.Success && result.Error != nil && !g.never {
		g.transient.Store(transientAffinityFailure(result.Error))
	}
}

func transientAffinityFailure(err *Error) bool {
	if err == nil || isInvalidGrantResultError(err) || isModelSupportResultError(err) || IsModelNotFoundError(err) {
		return false
	}
	switch err.HTTPStatus {
	case 401, 402, 403, 404:
		return false
	case 429:
		return temporaryCapacityCode(err.Code)
	}
	// Includes empty streams, bootstrap buffer errors and transport failures.
	return err.HTTPStatus == 0 || err.HTTPStatus == 408 || err.HTTPStatus >= 500 && err.HTTPStatus <= 599
}

func temporaryCapacityCode(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case transientRateLimitErrorCode, "turn_rate_limit_exceeded", "temporary_capacity", "capacity_exceeded", "server_overloaded":
		return true
	}
	return false
}

func (m *Manager) withRebindPolicy(ctx context.Context, providers []string, model string, opts core.Options) core.Options {
	p := m.selectionPolicy(ctx)
	if p == nil || (p.rebindOn != "quota" && p.rebindOn != "never" && len(p.neverRebindModels) == 0) || core.SingleAttempt(ctx) {
		return opts
	}
	selector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector)
	if !ok || selector == nil || !selector.failover {
		return opts
	}
	_, forced := p.neverRebindModels[strings.ToLower(canonicalModelKey(model))]
	never := forced || p.rebindOn == "never"
	if !never && p.rebindOn != "quota" {
		return opts
	}
	provider := affinityProviderKey(providers)
	// Parents are hints for cold children. Only an established binding can lock a session.
	id := selector.cachedStrictAuthID(ctx, provider, model, opts)
	if id == "" && selector.lcp {
		id = selector.historyPreferredAuth(ctx, provider, model, opts)
	}
	if id == "" {
		return opts
	}
	g := &sessionRebindGuard{original: id, never: never, explicitPin: pinnedAuthIDFromMetadata(opts.Metadata) != ""}
	if !never {
		// A new request may arrive while a previous transient failure is still cooling.
		m.mu.RLock()
		if a := m.credentials.get(id); a != nil && !a.Disabled {
			now := time.Now()
			if hasActiveAuthWideCooldown(a, now) {
				g.transient.Store(transientAffinityFailure(a.LastError))
			} else if state := a.ModelStates[m.modelResolver().selectionModelKeyForAuth(a, model)]; state != nil && state.Unavailable && state.NextRetryAfter.After(now) {
				g.transient.Store(transientAffinityFailure(state.LastError))
			}
		}
		m.mu.RUnlock()
	}
	metadata := make(map[string]any, len(opts.Metadata)+2)
	maps.Copy(metadata, opts.Metadata)
	metadata[rebindGuardKey] = g
	if never && !g.explicitPin {
		// Reuse the existing pin path so local limits, queueing and transport constraints stay live.
		metadata[core.PinnedAuthMetadataKey] = id
	}
	opts.Metadata = metadata
	return opts
}
