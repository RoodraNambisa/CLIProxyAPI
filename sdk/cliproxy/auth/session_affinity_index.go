package auth

import (
	"context"
	"strings"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// indexedSession has no ownership of the binding. Execution still commits it
// with the request's versioned snapshot after a successful attempt.
type indexedSession struct {
	priorities                                 *prioritySelectorCache
	models                                     schedulingModels
	policy                                     *routingRequestPolicy
	selector                                   *SessionAffinitySelector
	provider, model, primary, secondary, bound string
	across                                     bool
}

// Only the initial, unpinned single-provider attempt can use this shortcut.
// A nil pick without an error means that no quota or cursor was consumed;
// the existing selector handles aliases, custom policies and detailed errors.
func (m *Manager) tryIndexedSession(ctx context.Context, providers []string, model string, opts core.Options, tried map[string]struct{}, allowed func(*Auth) bool) (*Auth, ProviderExecutor, string, error, bool) {
	sticky, ok := m.selectorForContext(ctx).(*SessionAffinitySelector)
	if !ok || sticky == nil || sticky.cache == nil || !isBuiltInSelector(sticky.fallback) || m.scheduler == nil || m.publishingSelections.Load() != 0 ||
		len(providers) != 1 || len(tried) != 0 || opts.AuthRequestSlot == nil || selectionAttemptFromMetadata(opts.Metadata) != 0 ||
		authenticatedModelTarget(ctx, opts) != "" || pinnedAuthIDFromMetadata(opts.Metadata) != "" || core.ChatGPTWebUploadRequired(opts) {
		return nil, nil, "", nil, false
	}
	provider := strings.ToLower(strings.TrimSpace(providers[0]))
	executor, ok := m.Executor(provider)
	policy := routingPolicyFromContext(ctx)
	if !ok || policy == nil || policy.owner != m.scheduler.owner || provider == "chatgpt-web" ||
		canonicalModelKey(model) != strings.TrimSpace(model) || fillFirstRangeFromSelector(sticky.fallback) > 1 ||
		m.routeAwareSelectionRequiredForProviders(providers, model, tried) {
		return nil, nil, "", nil, false
	}
	primary, secondary := sticky.sessionIDs(ctx, opts)
	if primary == "" {
		if _, _, hasHistory := sticky.historyRequest(ctx, provider, model, opts); hasHistory {
			return nil, nil, "", nil, false
		}
	}
	session := indexedSession{priorities: &m.prioritySelectors, models: m.models, selector: sticky, policy: policy, provider: provider, model: canonicalModelKey(model), primary: primary, secondary: secondary}
	selected, err := m.scheduler.pickSingleWithSession(ctx, provider, model, opts, tried, &session, allowed)
	if selected == nil {
		if err != nil && (isAuthRequestLimitedError(err) || isModelCooldownError(err) || ctx.Err() != nil) {
			m.selectionCounters().fastPaths.Add(1)
			return nil, nil, "", err, true
		}
		return nil, nil, "", nil, false
	}
	if !m.schedulerSelectionCurrent(selected, opts) {
		return nil, nil, "", nil, false
	}
	m.selectionCounters().fastPaths.Add(1)
	if primary != "" {
		if session.bound != "" {
			sticky.cache.refreshMatching(provider+"::"+primary+"::"+session.model, session.bound)
		}
		if session.bound != "" && session.bound != selected.ID {
			selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, selected fallback | session=%s auth=%s provider=%s model=%s", truncateSessionID(primary), selected.ID, provider, model)
		} else {
			logAffinitySelection(ctx, session.bound == selected.ID, primary, selected.ID, provider, model)
		}
	}
	return m.selectionCounters().cloneSelectedAuth(selected), executor, provider, nil, true
}

// Work under the scheduler's existing provider lock. Inspect only the bound
// entry and the ready tier indexes. The request slot owns the winning lease.
func (q *indexedSession) pickLocked(ctx context.Context, shard *modelScheduler, preferWS bool, allowed func(*scheduledAuth) bool, limit func(*Auth) authRequestLimitPolicy, limiter *authRequestWindowLimiter) (*Auth, error) {
	accepts := func(e *scheduledAuth) bool {
		return e != nil && e.auth != nil && e.auth.ExecutionProvider() == q.provider && allowed(e) && (q.model == "" || q.models.ClientSupportsModel(e.auth.ID, q.model))
	}
	// Waiting for a cold shard can take longer than a manual rebind.
	// Resolve the binding only after acquiring the provider lock.
	if q.primary != "" {
		q.bound, _ = q.selector.cache.Get(q.provider + "::" + q.primary + "::" + q.model)
		if q.bound == "" && q.secondary != "" && q.secondary != q.primary {
			if _, found := q.selector.cache.Get(q.provider + "::" + q.secondary + "::" + q.model); found {
				// A parent's binding is only a preference.
				return nil, nil
			}
		}
	}
	var bound *scheduledAuth
	if q.bound != "" {
		q.across = q.selector.acrossPriorities || q.models.ModelHasAvailabilityGate(q.model)
		bound = shard.entries[q.bound]
		if bound == nil || !accepts(bound) {
			return nil, nil
		}
		if bound.state != scheduledStateReady {
			if !q.selector.failover {
				return nil, nil
			}
			bound = nil
		}
	}
	if bound != nil {
		if preferWS && !bound.meta.websocketEnabled {
			// A ready WebSocket in any priority can supersede a non-WS
			// binding. Let the compatibility path decide ambiguous cases.
			for _, bucket := range shard.readyByPriority {
				if len(bucket.ws.flat) > 0 {
					return nil, nil
				}
			}
		}
		if !q.selector.failover {
			if ok, block := limiter.availableAt(q.bound, limit(bound.auth), limiter.nowTime()); !ok {
				return nil, newAuthRequestLimitedError(block)
			}
		}
	}
	var limited authRequestLimitBlock
	// A preferred WebSocket must actually be reservable. A saturated WS
	// tier does not prevent the all-transports fallback.
	for ws := preferWS; ; ws = false {
		for _, priority := range shard.priorityOrder {
			bucket := shard.readyByPriority[priority]
			view := &bucket.all
			if ws {
				view = &bucket.ws
			}
			if len(view.flat) == 0 || !clientKeyPriorityAllowed(ctx, view.flat[0].auth) {
				continue
			}
			// Weighted debt, fixed fill groups and fill RPM have their own
			// accounting. Do not advance a different selector's cursor.
			strategy := q.policy.strategyForPriority(priority)
			if strategy == schedulerStrategyWeightedRoundRobin || strategy == schedulerStrategyCustom ||
				strategy == schedulerStrategyFillFirst && (q.policy.rangeForPriority(priority) > 1 || q.policy.rpmForPriority(priority) > 0) {
				return nil, nil
			}
			if bound != nil {
				if q.across || bound.meta.priority == priority {
					if q.policy.strategyForPriority(bound.meta.priority) == schedulerStrategyWeightedRoundRobin ||
						q.policy.strategyForPriority(bound.meta.priority) == schedulerStrategyFillFirst && q.policy.rpmForPriority(bound.meta.priority) > 0 {
						return nil, nil
					}
					limiter.counters().candidates.Add(1)
					ok, block := limiter.tryAcquireAt(q.bound, limit(bound.auth), limiter.nowTime())
					if ok {
						return bound.auth, nil
					}
					if block.stalePolicy || !q.selector.failover {
						return nil, nil
					}
					bound = nil
				} else if !q.selector.failover {
					return nil, nil
				}
			}
			if strategy == schedulerStrategyFillFirst {
				view = &bucket.fill
				if ws {
					view = &bucket.fillWS
				}
			}
			selected, block := q.pickView(view, priority, strategy, accepts, limit, limiter)
			if selected != nil {
				return selected, nil
			}
			limited = earlierAuthRequestLimitBlock(limited, block)
		}
		if !ws {
			break
		}
	}
	if !limited.limited() {
		return nil, nil
	}
	if len(shard.blocked) == 0 {
		return nil, newAuthRequestLimitedError(limited)
	}
	// Preserve the earliest eligible cooldown when the rest of the pool
	// is saturated. Visiting blocked entries alone avoids rebuilding all
	// credential snapshots on each rejection.
	now := limiter.nowTime()
	var earliest time.Time
	var failures candidateFailureChoice
	for _, entry := range shard.blocked {
		if !accepts(entry) {
			continue
		}
		if ok, block := limiter.availableAt(entry.auth.ID, limit(entry.auth), now); !ok {
			limited = earlierAuthRequestLimitBlock(limited, block)
			continue
		}
		if entry.nextRetryAt.IsZero() {
			continue
		}
		if earliest.IsZero() {
			earliest = entry.nextRetryAt
		}
		failures.observe(entry.auth, q.model)
	}
	if earliest.IsZero() {
		return nil, newAuthRequestLimitedError(limited)
	}
	err := WithStoredAuthFailure(newModelCooldownErrorUntil(q.model, q.provider, earliest, now), failures.latest())
	return nil, preferAuthRequestLimitError(err, limited)
}

func (q *indexedSession) pickView(view *readyView, priority int, strategy schedulerStrategy, allowed func(*scheduledAuth) bool, limit func(*Auth) authRequestLimitPolicy, limiter *authRequestWindowLimiter) (*Auth, authRequestLimitBlock) {
	var block authRequestLimitBlock
	pick := func() *Auth {
		var entry *scheduledAuth
		entry, block = view.pickWithRequestLimit(strategy, allowed, limit, limiter)
		if entry != nil {
			return entry.auth
		}
		return nil
	}
	if strategy != schedulerStrategyRoundRobin {
		return pick(), block
	}
	selector := q.priorities.choose(q.selector, priority, strategy, 1).(*RoundRobinSelector)
	selected := selector.pickWithCursor(q.provider+":"+q.model, func(last string) *Auth {
		previous := view.lastPicked
		view.lastPicked = last
		result := pick()
		view.lastPicked = previous
		return result
	})
	return selected, block
}

// The manager publishes a replacement before updating its scheduling index.
// Reject an obsolete lease before exposing the selection to any executor.
func (m *Manager) schedulerSelectionCurrent(a *Auth, opts core.Options) bool {
	if a == nil || a.installationID == "" {
		return true
	}
	m.mu.RLock()
	current := m.credentials.get(a.ID)
	fresh := current != nil && current.installationID == a.installationID && current.routingMetadataVersion == a.routingMetadataVersion
	m.mu.RUnlock()
	if fresh {
		return true
	}
	if opts.AuthRequestSlot != nil {
		opts.AuthRequestSlot.AbandonReservation()
	}
	// Heal a delayed same-ID publication once before using the full selector.
	m.RefreshSchedulerEntry(a.ID)
	return false
}

// The scheduler groups entries by their stored provider. Named compatibility
// channels may execute elsewhere. Keep both ends on the full selector.
func (s *authScheduler) recordProviderMapping(a *Auth, delta int) {
	if a == nil || a.Attributes["compat_name"] == "" {
		return
	}
	source, target := strings.ToLower(strings.TrimSpace(a.Provider)), a.ExecutionProvider()
	if source == target {
		return
	}
	if s.remappedProviders == nil {
		s.remappedProviders = make(map[string]int)
	}
	for _, key := range []string{source, target} {
		s.remappedProviders[key] += delta
		if s.remappedProviders[key] <= 0 {
			delete(s.remappedProviders, key)
		}
	}
}

// Model registration can follow credential installation. The compatibility
// selector sees these changes immediately, including case-folded model IDs.
// Do not skip an unindexed higher tier during this publication window.
func (p *providerScheduler) sessionCatalogMatches(shard *modelScheduler) bool {
	if shard.modelKey == "" {
		return true
	}
	reg := p.membership
	next, ids, reset := reg.ClientModelChanges(shard.sessionCatalogVersion)
	if shard.sessionCatalogVersion == next {
		return true
	}
	matches := func(id string) bool {
		return (shard.entries[id] != nil) == reg.ClientSupportsModel(id, shard.modelKey)
	}
	if reset {
		for id := range p.auths {
			if !matches(id) {
				return false
			}
		}
	} else {
		for _, id := range ids {
			if p.auths[id] != nil && !matches(id) {
				return false
			}
		}
	}
	shard.sessionCatalogVersion = next
	return true
}
