package auth

import (
	"context"
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

var errSpilloverBindingChanged = errors.New("sticky spillover binding changed")

func (p *routingRequestPolicy) spilloverEnabled(priority int) bool {
	if v, ok := p.prioritySpillover[priority]; ok {
		return v
	}
	return p.capacitySpillover
}
func (s *sessionBindingSnapshot) preserve() { s.mu.Lock(); s.preserveBinding = true; s.mu.Unlock() }

func (m *Manager) pickStickyCapacitySpillover(ctx context.Context, providers []string, model string, opts core.Options, tried map[string]struct{}, allowed func(*Auth) bool) (*Auth, ProviderExecutor, string, bool, error) {
	p := m.selectionPolicy(ctx)
	if p == nil || !p.spilloverPossible || m.admission == nil || p.strictAffinity {
		return nil, nil, "", false, nil
	}
	selector, ok := p.selector.(*SessionAffinitySelector)
	if !ok || selector == nil || !selector.failover || pinnedAuthIDFromMetadata(opts.Metadata) != "" || authenticatedModelTarget(ctx, opts) != "" || core.SingleAttempt(ctx) || !requestBodyReplayable(ctx, opts) {
		return nil, nil, "", false, nil
	}
	if gjson.GetBytes(opts.OriginalRequest, "previous_response_id").String() != "" || gjson.GetBytes(opts.OriginalRequest, "input.#(encrypted_content)").Exists() {
		return nil, nil, "", false, nil
	}
	binding := sessionBindingSnapshotFromOptions(opts, selector.cache)
	if binding == nil || !binding.allowSpillover {
		return nil, nil, "", false, nil
	}
	id := selector.cachedAuthID(affinityProviderKey(providers), selectionArgForSelector(selector, model), opts, ctx)
	if id == "" {
		return nil, nil, "", false, nil
	}
	if _, used := tried[id]; used {
		return nil, nil, "", false, nil
	}
	bound, exists := m.GetByID(id)
	if !exists {
		return nil, nil, "", false, nil
	}

	effective, enabled := p.effectiveSpillover(ctx, bound)
	if !enabled {
		return nil, nil, "", false, nil
	}
	names := append([]string(nil), providers...)
	sort.Strings(names)

	s := spilloverAttempt{bound: bound, selector: selector, binding: binding, policy: p, providers: providers, model: model, opts: opts, tried: tried, allowed: allowed}
	if !s.eligible(ctx, m, bound) || !m.fillRPMAvailable(bound, p) || (!selector.acrossPriorities && m.spilloverHigherPriorityReady(ctx, providers, model, opts, authPriority(bound), tried, allowed)) {
		return nil, nil, "", false, nil
	}
	s.prefix = admissionRoutePrefix(ctx, names, model)
	scopeKey := "spillover:" + s.prefix + bound.instanceID + ":" + string(opts.SourceFormat)
	s.group = admissionRouteGroup(effective.priority)
	s.initial = m.spilloverBlock(bound, scopeKey, effective)
	if s.initial == nil {
		return nil, nil, "", false, nil
	}
	waitErr := error(s.initial)
	if effective.queue.Enabled {
		waitErr = m.waitForCredential(ctx, scopeKey, s.group, effective.queue, opts, func() error { return s.tryBound(ctx, m) })
		if waitErr == nil {
			return s.selected, s.executor, s.selected.ExecutionProvider(), true, nil
		}
		if errors.Is(waitErr, errSpilloverBindingChanged) {
			return nil, nil, "", false, nil
		}
		var busy *admission.Busy
		if !errors.As(waitErr, &busy) || (busy.Kind != "full" && busy.Kind != "timeout") {
			return nil, nil, "", true, waitErr
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, "", true, err
	}

	return s.borrow(ctx, m, waitErr)
}

// The first capacity decision freezes the binding and queue across retries.
func (p *routingRequestPolicy) effectiveSpillover(ctx context.Context, bound *Auth) (stickySpilloverPolicy, bool) {
	effective := stickySpilloverPolicy{authID: bound.ID, instanceID: bound.instanceID, priority: authPriority(bound), enabled: p.spilloverEnabled(authPriority(bound)), queue: p.queue}
	if q, ok := p.priorityQueues[effective.priority]; ok {
		effective.queue = q
	}
	if logical := logicalFrom(ctx); logical != nil {
		logical.spillover.CompareAndSwap(nil, &effective)
		frozen := logical.spillover.Load()
		if frozen.authID != bound.ID || frozen.instanceID != bound.instanceID {
			return stickySpilloverPolicy{}, false
		}
		effective = *frozen
	}
	if !effective.enabled {
		return stickySpilloverPolicy{}, false
	}

	return effective, true
}

func (m *Manager) spilloverBlock(bound *Auth, scopeKey string, effective stickySpilloverPolicy) *authRequestLimitedError {
	id := bound.ID
	limiter := m.authRequestLimiter()
	policy := m.routingAuthRequestLimitPolicyForAuth(bound)
	available, block := limiter.availableAt(id, policy, limiter.nowTime())
	if available {
		if policy.concurrency <= 0 || !m.admission.Queue.HasWaiters(scopeKey) {
			return nil
		}
		block = authRequestLimitBlock{concurrency: policy.concurrency, priority: effective.priority}
	} else if block.concurrency == 0 {
		return nil
	}
	window := limiter.usageAt(id, policy, limiter.nowTime())
	if policy.limit > 0 && window.remaining <= 0 {
		return nil
	}
	return newAuthRequestLimitedError(block)

}

// This attempt lives only while waiting for the original credential or
// borrowing a free one. The queue callback revalidates instance and binding.
type spilloverAttempt struct {
	bound         *Auth
	selector      *SessionAffinitySelector
	binding       *sessionBindingSnapshot
	policy        *routingRequestPolicy
	providers     []string
	model         string
	opts          core.Options
	tried         map[string]struct{}
	allowed       func(*Auth) bool
	prefix, group string
	initial       *authRequestLimitedError
	selected      *Auth
	executor      ProviderExecutor
}

func (s *spilloverAttempt) eligible(ctx context.Context, m *Manager, a *Auth) bool {
	if a == nil || a.Disabled || a.instanceID != s.bound.instanceID || !slices.Contains(s.providers, a.ExecutionProvider()) || !clientKeyPriorityAllowed(ctx, a) || !credentialSupportsModelFormat(a, s.opts.SourceFormat, s.model) {
		return false
	}
	if s.allowed != nil && !s.allowed(a) {
		return false
	}
	if m.routingStrategyForPriority(authPriority(a), ctx) == schedulerStrategyWeightedRoundRobin && authWeight(a) <= 0 {
		return false
	}
	if blocked, _, _ := isAuthBlockedForModel(a, m.selectionModelForAuth(a, s.model), time.Now()); blocked {
		return false
	}
	return s.model == "" || m.AuthSupportsRouteModel(a, s.model) && registry.GetGlobalRegistry().ClientModelAvailable(a.ID, m.selectionModelForAuth(a, s.model))

}

func (s *spilloverAttempt) tryBound(ctx context.Context, m *Manager) error {
	id, bound, p := s.bound.ID, s.bound, s.policy
	selector, binding := s.selector, s.binding
	providers, model, opts, tried, allowed := s.providers, s.model, s.opts, s.tried, s.allowed
	limiter, initial := m.authRequestLimiter(), s.initial
	if err := ctx.Err(); err != nil {
		return err
	}
	current, ok := m.GetByID(id)
	if !ok || !s.eligible(ctx, m, current) || !m.fillRPMAvailable(current, p) {
		return errSpilloverBindingChanged
	}
	binding.mu.Lock()
	same := selector.cache.bindingVersion(binding.key) == binding.version
	binding.mu.Unlock()
	if !same {
		return errSpilloverBindingChanged
	}
	policy := m.routingAuthRequestLimitPolicyForAuth(current)
	if m.routingStrategyForPriority(authPriority(current), ctx) == schedulerStrategyWeightedRoundRobin {
		// Avoid scanning the pool on busy wakeups. Once ready, reserve and
		// charge through the normal pin path so an abandoned slot refunds both.
		if ready, block := limiter.availableAt(id, policy, limiter.nowTime()); !ready {
			if block.concurrency == 0 {
				return errSpilloverBindingChanged
			}
			return &admission.Busy{Kind: "concurrency", Reason: initial.Error()}
		}
		filter := func(a *Auth) bool {
			return (a.ID != id || a.instanceID == bound.instanceID) && (allowed == nil || allowed(a))
		}
		picked, exec, _, err := m.pickMixedWithPin(ctx, providers, model, opts, tried, filter, id)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if block := queueCapacityBlock(err); block != nil && block.concurrency > 0 {
				return &admission.Busy{Kind: "concurrency", Reason: initial.Error()}
			}
			return errSpilloverBindingChanged
		}
		s.selected, s.executor = picked, exec
		return nil
	}
	policy.requestSlot = opts.AuthRequestSlot
	if acquired, b := limiter.tryAcquireAt(id, policy, limiter.nowTime()); !acquired {
		if b.concurrency == 0 {
			return errSpilloverBindingChanged
		}
		return &admission.Busy{Kind: "concurrency", Reason: initial.Error()}
	}
	if policy.limit == 0 && p.strategyForPriority(authPriority(current)) == schedulerStrategyFillFirst {
		rpm := p.rpmForPriority(authPriority(current))
		if rpm > 0 && !m.fillFirstLimiter().tryAcquireAt(id, rpm, m.fillFirstLimiter().nowTime()) {
			if opts.AuthRequestSlot != nil {
				opts.AuthRequestSlot.FinishReservation()()
			}
			return errSpilloverBindingChanged
		}
	}
	s.selected = current
	s.executor, _ = m.Executor(current.ExecutionProvider())
	return nil

}

// Borrowing does not mutate the sticky binding and must not overtake a
// waiter already queued for the alternative credential.
func (s *spilloverAttempt) borrow(ctx context.Context, m *Manager, waitErr error) (*Auth, ProviderExecutor, string, bool, error) {
	p, providers, model, opts, tried, allowed := s.policy, s.providers, s.model, s.opts, s.tried, s.allowed
	var selected *Auth
	var executor ProviderExecutor
	fallback := *p
	fallback.selector = baseSelector(s.selector)
	fallbackCtx := context.WithValue(ctx, routingRequestPolicyKey{}, &fallback)
	excluded := make(map[string]struct{}, len(tried)+1)
	for key := range tried {
		excluded[key] = struct{}{}
	}
	excluded[s.bound.ID] = struct{}{}
	borrowingAllowed := func(a *Auth) bool {
		if allowed != nil && !allowed(a) {
			return false
		}
		return !m.admission.Queue.HasWaiters("spillover:" + s.prefix + a.instanceID + ":" + string(opts.SourceFormat))
	}
	genericScope := "route:" + s.prefix + ":" + string(opts.SourceFormat)
	var provider string
	err := m.admission.Queue.TryNow(genericScope, s.group, func() error {
		var errPick error
		selected, executor, provider, errPick = m.pickNextMixedImmediate(fallbackCtx, providers, model, opts, excluded, borrowingAllowed)
		return errPick
	})
	if err != nil {
		return nil, nil, "", true, waitErr
	}
	s.binding.preserve()
	return selected, executor, provider, true, nil
}

// Existing priority policy still takes precedence unless cross-priority affinity is enabled.
func (m *Manager) spilloverHigherPriorityReady(ctx context.Context, providers []string, model string, opts core.Options, priority int, tried map[string]struct{}, allowed func(*Auth) bool) bool {
	s := m.scheduler
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, name := range providers {
		provider := s.providers[name]
		if provider == nil {
			continue
		}
		provider.mu.Lock()
		shard := provider.ensureModelLocked(canonicalModelKey(model), time.Now(), core.ChatGPTWebUploadRequired(opts))
		found := false
		if shard != nil {
			shard.promoteExpiredLocked(time.Now())
			for _, tier := range shard.priorityOrder {
				if tier <= priority {
					break
				}
				bucket := shard.readyByPriority[tier]
				if bucket == nil {
					continue
				}
				predicate := func(e *scheduledAuth) bool {
					_, used := tried[e.auth.ID]
					return !used && clientKeyPriorityAllowed(ctx, e.auth) && credentialSupportsModelFormat(e.auth, opts.SourceFormat, model) && (allowed == nil || allowed(e.auth)) && registry.GetGlobalRegistry().ClientModelAvailable(e.auth.ID, canonicalModelKey(model))
				}
				candidate, _ := bucket.fill.firstFillAvailable(s.requestLimitPolicyForAuthLocked, s.requestLimiter, predicate)
				if candidate != nil {
					found = true
					break
				}
			}
		}
		provider.mu.Unlock()
		if found {
			return true
		}
	}
	return false
}

// One immutable policy is shared by every attempt in a logical request.
type stickySpilloverPolicy struct {
	authID, instanceID string
	priority           int
	enabled            bool
	queue              config.AdmissionQueue
}
