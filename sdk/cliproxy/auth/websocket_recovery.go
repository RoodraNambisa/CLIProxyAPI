package auth

import (
	"context"
	"encoding/hex"
	"iter"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// WebsocketRouteReady checks the previous owner's live model state, including
// aliases. Normal selection still enforces access, capacity and routing policy.
func (m *Manager) WebsocketRouteReady(a *Auth, model string) bool {
	if !m.AuthSupportsRouteModel(a, model) {
		return false
	}
	selected := m.modelResolver().selectionModelForAuth(a, model)
	blocked, _, _ := isAuthBlockedForModel(a, canonicalModelKey(selected), time.Now())
	return !blocked && m.models.ClientModelAvailable(a.ID, selected)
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

// The manager indexes stored providers. Only named compatibility channels
// can execute under a different name. Keep normal scans provider-local.
func (m *Manager) websocketRecoveryIDs(providers []string) iter.Seq[string] {
	sources := providers
	s := m.scheduler
	s.mu.RLock()
	for _, name := range providers {
		if s.remappedProviders[name] == 0 {
			continue
		}
		sources = slices.Clone(providers)
		for source := range s.remappedProviders {
			if !slices.Contains(providers, source) {
				sources = append(sources, source)
			}
		}
		break
	}
	s.mu.RUnlock()

	// Advance the existing index only under the read lock. Release it for
	// every candidate lookup, which rechecks membership after any updates.
	// A healthy sibling short-circuits without copying the provider bucket.
	return func(yield func(string) bool) {
		for _, source := range sources {
			m.mu.RLock()
			for id := range m.credentials.providerIDs(source) {
				m.mu.RUnlock()
				if !yield(id) {
					return
				}
				m.mu.RLock()
			}
			m.mu.RUnlock()
		}
	}
}

// Use the same read-only counters as the routing preview. A concurrency
// lease has no known release time. Never charge an attempt or advance RPM.
func (m *Manager) websocketRecoveryCapacity(a *Auth, policy *routingRequestPolicy, now time.Time, failed bool) (bool, time.Time) {
	limits := m.routingAuthRequestLimitPolicyForAuth(a)
	if !failed && limits.concurrency > 0 && m.admission != nil &&
		m.admission.Traffic.Lookup("credential", a.ID).Snapshot(now).Active >= limits.concurrency {
		return false, time.Time{}
	}
	if limits.limit > 0 {
		usage := m.authRequestLimiter().usageAt(a.ID, limits, now)
		if usage.remaining <= 0 {
			return false, usage.resetAt
		}
	} else if policy.strategyForPriority(limits.priority) == schedulerStrategyFillFirst &&
		!m.fillFirstLimiter().availableAt(a.ID, policy.rpmForPriority(limits.priority), now) {
		return false, now.Truncate(time.Minute).Add(time.Minute)
	}
	return true, time.Time{}
}

// A replay opens a new logical request. The current key lease will be
// released, but its RPM charge will still count towards the next admission.
func (m *Manager) websocketReplayKeyAvailable(ctx context.Context, now time.Time) bool {
	digest, required := clientKeyScope(ctx)
	if digest == [32]byte{} || m.admission == nil {
		return true
	}
	keys := m.admission.KeySnapshots([]string{hex.EncodeToString(digest[:16])}, now)
	if len(keys) == 0 {
		return !required
	}
	key := keys[0]
	if logicalFrom(ctx) != nil {
		key.Active--
	}
	return (key.RPMLimit <= 0 || key.WindowUsed < key.RPMLimit) && (key.Limit <= 0 || key.Active < key.Limit) && key.Queued == 0
}

// Preview a fresh replay without picking, refreshing, rotating an alias pool
// or creating a model shard. The failed owner can contribute a deadline only.
func (m *Manager) websocketRecoveryPool(ctx context.Context, providers []string, model string, opts core.Options, failedID string, rounds ...*requestRoundState) (bool, time.Time) {
	if m == nil || m.scheduler == nil || ctx == nil || ctx.Err() != nil {
		return false, time.Time{}
	}
	epoch := m.routingEpoch.Load()
	policy := m.selectionPolicy(ctx)
	now := time.Now()
	if policy == nil || epoch&1 != 0 || m.routingPublications.Load() != 0 || !m.websocketReplayKeyAvailable(ctx, now) {
		return false, time.Time{}
	}
	ctx = withClientKeyPrioritySnapshot(ctx, policy)
	providers = normalizeProviderKeys(providers)
	var round requestRoundState
	if len(rounds) > 0 && rounds[0] != nil {
		round = *rounds[0]
	}
	_, maxCredentials, _ := m.retrySettings(ctx)
	// A stream failure may arrive after selection returned. A pinned
	// continuation could only have attempted the owner in that round.
	if len(round.attempted) == 0 && (maxCredentials > 0 || len(policy.priorityMaxRetries) != 0) {
		owner, _ := m.scheduler.previewMeta(failedID)
		if owner.auth == nil {
			return false, time.Time{}
		}
		round.attempted, round.attemptedByPriority = nil, nil
		round.markAttempted(owner.auth)
	}
	allowed := m.roundPickAllowed(&round, maxCredentials, ctx)
	reg := m.models
	gates := reg.RoutingAvailability()
	route := canonicalModelKey(model)
	preview := previewScope{RoutingPreview: &RoutingPreview{AsOf: now}, previewInputs: m.previewInputs(ctx, m.modelResolver()), ctx: ctx, cfg: m.currentConfig()}
	var earliest time.Time
	needsImage := slices.Contains(providers, "chatgpt-web") && (opts.Metadata[core.ImageGenerationResultStateMetadataKey] != nil ||
		requestHasImageGenerationToolForFallback(core.Request{}, opts))
	for id := range m.websocketRecoveryIDs(providers) {
		if ctx.Err() != nil {
			return false, time.Time{}
		}
		meta, missing := m.scheduler.previewMeta(id)
		a := meta.auth
		if missing != "" || a == nil || a.RuntimeInstanceRetired() || !clientKeyPriorityAllowed(ctx, a) ||
			!credentialSupportsModelFormat(m.models, a, opts.SourceFormat, model) ||
			(policy.strategyForPriority(meta.priority) == schedulerStrategyWeightedRoundRobin && authWeight(a) <= 0) {
			continue
		}
		provider := a.ExecutionProvider()
		if !slices.Contains(providers, provider) {
			continue
		}
		m.mu.RLock()
		current := m.credentials.get(id)
		live := current != nil && current.installationID == a.installationID && current.routingMetadataVersion == a.routingMetadataVersion &&
			m.executors.lookup(provider) != nil && !m.credentials.selectionBlockedLocked(id)
		m.mu.RUnlock()
		if !live || !m.authSupportsRouteModel(a, model) {
			continue
		}
		selected := preview.routes.selectionModelKeyForAuth(a, model)
		blocked, reason, next := isAuthBlockedForModelWithExpiry(a, selected, now, meta.accessTokenExpiresAt, meta.hasAccessTokenExpiry)
		if core.ChatGPTWebUploadRequired(opts) {
			blocked, _, next = withChatGPTWebUploadBlock(blocked, reason, next, meta.uploadCooldownUntil, now)
		}
		if blocked && next.IsZero() {
			continue
		}
		if provider == "chatgpt-web" && needsImage {
			if unavailable, reset := chatGPTWebImageCapabilityUnavailable(a, now); unavailable {
				if !reset.After(now) {
					continue
				}
				if reset.After(next) {
					next = reset
				}
			}
		}
		var row RoutingRow
		if !preview.poolAvailable(a, &meta, &row, model, selected) {
			if row.RetryAt == 0 {
				continue
			}
			if retry := time.UnixMilli(row.RetryAt); retry.After(next) {
				next = retry
			}
		}
		capacity, reset := m.websocketRecoveryCapacity(a, policy, now, id == failedID)
		if reset.After(next) {
			next = reset
		}
		// A closed registry gate prevents replay. Still retain the credential's
		// known cooldown as a retry hint, even while the gate hides the route.
		if next.IsZero() && capacity && id != failedID && gates.Available(id, selected, now) && gates.Available(id, route, now) {
			if _, tried := round.tried[id]; tried || !allowed(a) {
				continue
			}
			return ctx.Err() == nil && m.routingEpoch.Load() == epoch && m.routingPublications.Load() == 0, time.Time{}
		}
		if next.After(now) && (earliest.IsZero() || next.Before(earliest)) {
			earliest = next
		}
	}
	if ctx.Err() != nil || m.routingEpoch.Load() != epoch || m.routingPublications.Load() != 0 {
		return false, time.Time{}
	}
	return false, earliest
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
