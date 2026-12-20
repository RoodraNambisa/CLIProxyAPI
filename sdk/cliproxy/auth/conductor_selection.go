package auth

import (
	"context"
	"errors"
	"iter"
	"maps"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func (m *Manager) useSchedulerFastPath(contexts ...context.Context) bool {
	if m == nil || m.scheduler == nil {
		return false
	}
	return isBuiltInSelector(m.selectorForContext(contexts...)) && m.publishingSelections.Load() == 0
}

func shouldRetrySchedulerPick(err error) bool {
	if err == nil {
		return false
	}
	var cooldownErr *modelCooldownError
	if errors.As(err, &cooldownErr) {
		return true
	}
	var authErr *Error
	if !errors.As(err, &authErr) || authErr == nil {
		return false
	}
	return authErr.Code == "auth_not_found" || authErr.Code == "auth_unavailable"
}

func (m *Manager) routeAwareSelectionRequired(auth *Auth, routeModel string) bool {
	if auth == nil || strings.TrimSpace(routeModel) == "" {
		return false
	}
	return m.selectionModelKeyForAuth(auth, routeModel) != canonicalModelKey(routeModel)
}

func (m *Manager) routeAwareSelectionRequiredForProviders(providers []string, routeModel string, tried map[string]struct{}) bool {
	if m == nil || strings.TrimSpace(routeModel) == "" {
		return false
	}
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		provider = strings.ToLower(strings.TrimSpace(provider))
		if provider == "" {
			continue
		}
		providerSet[provider] = struct{}{}
		if m.oauthModelAliasMayRewrite(provider, routeModel) {
			return true
		}
	}
	if len(providerSet) == 0 {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for provider := range providerSet {
		if index := m.indexes.providers.retries[provider]; index != nil && len(index.aliases) > 0 {
			_, candidates := modelAliasLookupCandidates(routeModel)
			for _, key := range candidates {
				if index.aliases[strings.ToLower(strings.TrimSpace(key))] > 0 {
					return true
				}
			}
		}
		for id := range m.indexes.providers.prefixed[provider] {
			candidate := m.auths[id]
			if candidate == nil || candidate.Disabled || m.authSelectionBlockedLocked(id) {
				continue
			}
			if _, used := tried[id]; used {
				continue
			}
			if m.routeAwareSelectionRequired(candidate, routeModel) {
				return true
			}
		}
	}
	return false
}

// A pin normally has exactly one possible record, even in a large pool.
// Weighted sticky compensation needs the full eligible set to compute debt.
// Caller holds m.mu for reading.
func (m *Manager) candidatesForPinLocked(pin string, trackWeight bool) (iter.Seq[*Auth], int) {
	if pin == "" || trackWeight {
		return maps.Values(m.auths), len(m.auths)
	}
	return func(yield func(*Auth) bool) {
		if a := m.auths[pin]; a != nil && a.ID == pin {
			yield(a)
		}
	}, 1
}

func (m *Manager) pickNextLegacy(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}) (*Auth, ProviderExecutor, error) {
	selectionRuntime.compatibilityPaths.Add(1)
	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	trackPin := m.trackWeightedSessionPin(ctx, pinnedAuthID)
	registryRef := registry.GetGlobalRegistry()

	m.mu.RLock()
	executor, okExecutor := m.executors[provider]
	if !okExecutor {
		m.mu.RUnlock()
		return nil, nil, &Error{Code: "executor_not_found", Message: "executor not registered"}
	}
	pool, capacity := m.candidatesForPinLocked(pinnedAuthID, trackPin)
	candidates := make([]*Auth, 0, capacity)
	modelKey := strings.TrimSpace(model)
	// Always use base model name (without thinking suffix) for auth matching.
	if modelKey != "" {
		parsed := thinking.ParseSuffix(modelKey)
		if parsed.ModelName != "" {
			modelKey = strings.TrimSpace(parsed.ModelName)
		}
	}
	for candidate := range pool {
		if candidate.ExecutionProvider() != provider || candidate.Disabled || m.authSelectionBlockedLocked(candidate.ID) {
			continue
		}
		if !credentialSupportsModelFormat(candidate, opts.SourceFormat, model) || !clientKeyPriorityAllowed(ctx, candidate) {
			continue
		}
		candidates = append(candidates, cloneAuthForRequestSelection(candidate, opts))
	}
	m.mu.RUnlock()
	if modelKey != "" {
		filtered := candidates[:0]
		for _, candidate := range candidates {
			if authenticatedModelTarget(ctx, opts) == candidate.ID || (m.authSupportsRouteModel(registryRef, candidate, model) && registryRef.ClientModelAvailable(candidate.ID, m.selectionModelForAuth(candidate, model))) {
				filtered = append(filtered, candidate)
			}
		}
		candidates = filtered
	}
	candidates = m.weightedEligibleAuths(candidates, ctx)
	var pinPool []*Auth
	if trackPin {
		pinPool = candidates
		candidates = nil
		if pinned := authFromListByID(pinPool, pinnedAuthID); pinned != nil {
			candidates = []*Auth{pinned}
		}
	}
	if len(candidates) == 0 {
		return nil, nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	if authenticatedModelTarget(ctx, opts) != "" && !sdkaccess.CredentialTargetRespectsRequestLimit(ctx) {
		available, err := m.availableAuthsForRouteModelFiltered(candidates, provider, model, opts, time.Now(), nil)
		if err != nil {
			return nil, nil, err
		}
		if err := m.reserveTargetConcurrency(available[0], opts); err != nil {
			return nil, nil, err
		}
		return cloneSelectedAuth(available[0]), executor, nil
	}
	requestLimiter := m.authRequestLimiter()
	requestBlocked := authRequestLimitBlock{}
	dynamicallyLimited := make(map[string]struct{})
	strictBoundAuthID := ""
	if sessionSelector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector); ok && sessionSelector != nil && !sessionSelector.failover {
		strictBoundAuthID = sessionSelector.cachedStrictAuthID(ctx, provider, selectionArgForSelector(m.selectorForContext(ctx), model), opts)
		for _, candidate := range candidates {
			if candidate == nil || candidate.ID != strictBoundAuthID {
				continue
			}
			now := requestLimiter.nowTime()
			if blocked, _, _ := isAuthBlockedForModel(candidate, m.selectionModelForAuth(candidate, model), now); blocked {
				break
			}
			policy := m.routingAuthRequestLimitPolicyForAuth(candidate)
			if available, block := requestLimiter.availableAt(candidate.ID, policy, now); !available {
				return nil, nil, newAuthRequestLimitedError(block)
			}
			break
		}
	}
	for {
		now := requestLimiter.nowTime()
		reservation := weightedRequestReservation{manager: m, options: opts, now: now, blocked: &requestBlocked, rejected: dynamicallyLimited}
		pickAllowed := func(auth *Auth) bool {
			if auth == nil {
				return false
			}
			if _, used := tried[auth.ID]; used {
				return false
			}
			if _, limited := dynamicallyLimited[auth.ID]; limited {
				return false
			}
			if strictBoundAuthID != "" && auth.ID != strictBoundAuthID {
				return true
			}
			if strictBoundAuthID != "" {
				if blocked, _, _ := isAuthBlockedForModel(auth, m.selectionModelForAuth(auth, model), now); blocked {
					return true
				}
			}
			policy := m.routingAuthRequestLimitPolicyForAuth(auth)
			available, block := requestLimiter.availableAt(auth.ID, policy, now)
			if !available {
				requestBlocked = earlierAuthRequestLimitBlock(requestBlocked, block)
			}
			return available
		}

		var selected *Auth
		if bound, handled, errPick := m.pickBoundAcrossPriorities(ctx, candidates, provider, model, opts, now, pickAllowed); handled {
			if errPick != nil {
				return nil, nil, preferAuthRequestLimitError(errPick, requestBlocked)
			}
			selected = bound
			reservation.chargeAcross(ctx, provider, model, bound, candidates, pickAllowed)
		} else if picked, handled, _, errPick := m.pickLegacyFillFirstRangeAuthWithDeferredBinding(ctx, provider, model, opts, candidates, pickAllowed); handled {
			if errPick != nil {
				return nil, nil, preferAuthRequestLimitError(errPick, requestBlocked)
			}
			selected = picked
		} else {
			available, errAvailable := m.availableAuthsForRouteModelFilteredForContext(ctx, candidates, provider, model, opts, now, pickAllowed)
			if errAvailable != nil {
				return nil, nil, preferAuthRequestLimitError(errAvailable, requestBlocked)
			}
			var errPick error
			selected, errPick = reservation.pick(ctx, provider, model, available)
			if isBuiltInSelector(m.selectorForContext(ctx)) {
				errPick = restoreModelCooldownErrorModel(errPick, model)
			}
			if reservation.stalePolicy {
				requestBlocked = authRequestLimitBlock{}
				clear(dynamicallyLimited)
				continue
			}
			if errPick != nil {
				return nil, nil, preferAuthRequestLimitError(errPick, requestBlocked)
			}
			if selected != nil {
				selected = authFromListByID(available, selected.ID)
			}
			if selected == nil {
				return nil, nil, &Error{Code: "auth_not_found", Message: "selector returned unavailable auth"}
			}
		}
		if selected == nil {
			return nil, nil, preferAuthRequestLimitError(&Error{Code: "auth_not_found", Message: "selector returned no auth"}, requestBlocked)
		}
		if trackPin && len(pinPool) > 1 {
			reservation.chargeAcross(ctx, provider, model, selected, pinPool, pickAllowed)
		}
		if !reservation.acquire(selected) {
			if reservation.stalePolicy {
				requestBlocked = authRequestLimitBlock{}
				clear(dynamicallyLimited)
				continue
			}
			continue
		}
		authCopy := cloneSelectedAuth(selected)
		if !selected.indexAssigned {
			m.mu.Lock()
			if current := m.auths[authCopy.ID]; current != nil &&
				current.instanceID == selected.instanceID &&
				!current.indexAssigned {
				current.EnsureIndex()
				authCopy = current.Clone()
			}
			m.mu.Unlock()
		}
		return authCopy, executor, nil
	}
}

func (m *Manager) pickNextImmediate(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}) (*Auth, ProviderExecutor, error) {
	ctx = cliproxyexecutor.WithResponseGuardRequest(m.WithRoutingPolicySnapshot(ctx))
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	allowed := clientKeyPriorityFilter(ctx, nil)
	m.triggerDueChatGPTWebImageQuotaRefreshes([]string{provider}, model, opts, tried, allowed, false)
	if authenticatedModelTarget(ctx, opts) != "" || !m.useSchedulerFastPath(ctx) {
		auth, executor, errPick := m.pickNextLegacy(ctx, provider, model, opts, tried)
		if errPick != nil {
			errPick = m.preferChatGPTWebImageQuotaError(errPick, []string{provider}, model, opts, tried, allowed)
		}
		return auth, executor, errPick
	}
	if m.routeAwareSelectionRequiredForProviders([]string{provider}, model, tried) {
		auth, executor, errPick := m.pickNextLegacy(ctx, provider, model, opts, tried)
		if errPick != nil {
			errPick = m.preferChatGPTWebImageQuotaError(errPick, []string{provider}, model, opts, tried, allowed)
		}
		return auth, executor, errPick
	}
	executor, okExecutor := m.Executor(provider)
	if !okExecutor {
		return nil, nil, &Error{Code: "executor_not_found", Message: "executor not registered"}
	}
	selectionRuntime.fastPaths.Add(1)
	selected, errPick := m.scheduler.pickSingle(ctx, provider, model, opts, tried)
	if errPick != nil && model != "" && shouldRetrySchedulerPick(errPick) {
		if id := pinnedAuthIDFromMetadata(opts.Metadata); id != "" {
			m.RefreshSchedulerEntry(id)
		} else {
			m.refreshSchedulerRoute([]string{provider}, model)
		}
		selected, errPick = m.scheduler.pickSingle(ctx, provider, model, opts, tried)
	}
	if errPick != nil {
		return nil, nil, m.preferChatGPTWebImageQuotaError(errPick, []string{provider}, model, opts, tried, allowed)
	}
	if selected == nil {
		return nil, nil, &Error{Code: "auth_not_found", Message: "selector returned no auth"}
	}
	if !m.schedulerSelectionCurrent(selected, opts) {
		return m.pickNextLegacy(ctx, provider, model, opts, tried)
	}
	authCopy := cloneSelectedAuth(selected)
	if !selected.indexAssigned {
		m.mu.Lock()
		if current := m.auths[authCopy.ID]; current != nil && !current.indexAssigned {
			current.EnsureIndex()
			authCopy = current.Clone()
		}
		m.mu.Unlock()
	}
	return authCopy, executor, nil
}

func (m *Manager) pickNextMixedLegacy(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, pickAllowed func(*Auth) bool) (*Auth, ProviderExecutor, string, error) {
	return m.pickMixedWithPin(ctx, providers, model, opts, tried, pickAllowed, pinnedAuthIDFromMetadata(opts.Metadata))
}

// A queue pin is local to selection. It must not become a caller-supplied
// credential target or change the metadata used by later attempts.
func (m *Manager) pickMixedWithPin(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, pickAllowed func(*Auth) bool, pinnedAuthID string) (*Auth, ProviderExecutor, string, error) {
	selectionRuntime.compatibilityPaths.Add(1)
	trackPin := m.trackWeightedSessionPin(ctx, pinnedAuthID)

	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		p := strings.TrimSpace(strings.ToLower(provider))
		if p == "" {
			continue
		}
		providerSet[p] = struct{}{}
	}
	if len(providerSet) == 0 {
		return nil, nil, "", &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	registryRef := registry.GetGlobalRegistry()

	m.mu.RLock()
	pool, capacity := m.candidatesForPinLocked(pinnedAuthID, trackPin)
	candidates := make([]*Auth, 0, capacity)
	executors := make(map[string]ProviderExecutor, len(providerSet))
	for providerKey := range providerSet {
		if executor := m.executors[providerKey]; executor != nil {
			executors[providerKey] = executor
		}
	}
	modelKey := strings.TrimSpace(model)
	// Always use base model name (without thinking suffix) for auth matching.
	if modelKey != "" {
		parsed := thinking.ParseSuffix(modelKey)
		if parsed.ModelName != "" {
			modelKey = strings.TrimSpace(parsed.ModelName)
		}
	}
	video := videoRoute(opts)
	for candidate := range pool {
		if candidate == nil || candidate.Disabled || m.authSelectionBlockedLocked(candidate.ID) {
			continue
		}
		if !credentialSupportsModelFormat(candidate, opts.SourceFormat, model) || !clientKeyPriorityAllowed(ctx, candidate) {
			continue
		}
		providerKey := candidate.ExecutionProvider()
		if providerKey == "" {
			continue
		}
		if _, ok := providerSet[providerKey]; !ok {
			continue
		}
		if _, ok := executors[providerKey]; !ok {
			continue
		}
		// Strict bindings can check the limiter before the round predicate.
		if video != nil && !video.allows(candidate, m.currentConfig()) {
			continue
		}
		candidates = append(candidates, cloneAuthForRequestSelection(candidate, opts))
	}
	m.mu.RUnlock()
	if modelKey != "" {
		filtered := candidates[:0]
		for _, candidate := range candidates {
			if authenticatedModelTarget(ctx, opts) == candidate.ID || (m.authSupportsRouteModel(registryRef, candidate, model) && registryRef.ClientModelAvailable(candidate.ID, m.selectionModelForAuth(candidate, model))) {
				filtered = append(filtered, candidate)
			}
		}
		candidates = filtered
	}
	candidates = m.weightedEligibleAuths(candidates, ctx)
	var pinPool []*Auth
	if trackPin {
		pinPool = candidates
		candidates = nil
		if pinned := authFromListByID(pinPool, pinnedAuthID); pinned != nil {
			candidates = []*Auth{pinned}
		}
	}
	if len(candidates) == 0 {
		return nil, nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	selectorProvider := "mixed"
	if len(providerSet) == 1 {
		for providerKey := range providerSet {
			selectorProvider = providerKey
		}
	}
	if authenticatedModelTarget(ctx, opts) != "" && !sdkaccess.CredentialTargetRespectsRequestLimit(ctx) {
		available, err := m.availableAuthsForRouteModelFiltered(candidates, selectorProvider, model, opts, time.Now(), pickAllowed)
		if err != nil {
			return nil, nil, "", err
		}
		selected := cloneSelectedAuth(available[0])
		if err := m.reserveTargetConcurrency(selected, opts); err != nil {
			return nil, nil, "", err
		}
		return selected, executors[selected.ExecutionProvider()], selected.ExecutionProvider(), nil
	}
	requestLimiter := m.authRequestLimiter()
	requestBlocked := authRequestLimitBlock{}
	dynamicallyLimited := make(map[string]struct{})
	strictBoundAuthID := ""
	if sessionSelector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector); ok && sessionSelector != nil && !sessionSelector.failover {
		strictBoundAuthID = sessionSelector.cachedStrictAuthID(ctx, selectorProvider, selectionArgForSelector(m.selectorForContext(ctx), model), opts)
		// The fill-first RPM path can select without invoking the session
		// selector. Keep an established strict binding authoritative there too.
		if video != nil && strictBoundAuthID != "" && authenticatedModelTarget(ctx, opts) == "" {
			bound := authFromListByID(candidates, strictBoundAuthID)
			if bound == nil {
				return nil, nil, "", newStrictSessionAffinityError("session bound auth cannot serve this video request")
			}
			candidates = []*Auth{bound}
		}
		for _, candidate := range candidates {
			if candidate == nil || candidate.ID != strictBoundAuthID {
				continue
			}
			now := requestLimiter.nowTime()
			if blocked, _, _ := isAuthBlockedForModel(candidate, m.selectionModelForAuth(candidate, model), now); blocked {
				break
			}
			policy := m.routingAuthRequestLimitPolicyForAuth(candidate)
			if available, block := requestLimiter.availableAt(candidate.ID, policy, now); !available {
				return nil, nil, "", newAuthRequestLimitedError(block)
			}
			break
		}
	}
	for {
		now := requestLimiter.nowTime()
		reservation := weightedRequestReservation{manager: m, options: opts, now: now, blocked: &requestBlocked, rejected: dynamicallyLimited}
		pickAllowedForSelection := func(auth *Auth) bool {
			if auth == nil {
				return false
			}
			if _, used := tried[auth.ID]; used {
				return false
			}
			if _, limited := dynamicallyLimited[auth.ID]; limited {
				return false
			}
			if pickAllowed != nil && !pickAllowed(auth) {
				return false
			}
			if strictBoundAuthID != "" && auth.ID != strictBoundAuthID {
				return true
			}
			if strictBoundAuthID != "" {
				if blocked, _, _ := isAuthBlockedForModel(auth, m.selectionModelForAuth(auth, model), now); blocked {
					return true
				}
			}
			policy := m.routingAuthRequestLimitPolicyForAuth(auth)
			available, block := requestLimiter.availableAt(auth.ID, policy, now)
			if !available {
				requestBlocked = earlierAuthRequestLimitBlock(requestBlocked, block)
			}
			return available
		}

		var selected *Auth
		if bound, handled, errPick := m.pickBoundAcrossPriorities(ctx, candidates, selectorProvider, model, opts, now, pickAllowedForSelection); handled {
			if errPick != nil {
				return nil, nil, "", preferAuthRequestLimitError(errPick, requestBlocked)
			}
			selected = bound
			reservation.chargeAcross(ctx, selectorProvider, model, bound, candidates, pickAllowedForSelection)
		} else if picked, handled, _, errPick := m.pickLegacyFillFirstRangeAuthWithDeferredBinding(ctx, selectorProvider, model, opts, candidates, pickAllowedForSelection); handled {
			if errPick != nil {
				return nil, nil, "", preferAuthRequestLimitError(errPick, requestBlocked)
			}
			selected = picked
		} else {
			available, errAvailable := m.availableAuthsForRouteModelFilteredForContext(ctx, candidates, selectorProvider, model, opts, now, pickAllowedForSelection)
			if errAvailable != nil {
				return nil, nil, "", preferAuthRequestLimitError(errAvailable, requestBlocked)
			}
			var errPick error
			selected, errPick = reservation.pick(ctx, selectorProvider, model, available)
			if isBuiltInSelector(m.selectorForContext(ctx)) {
				errPick = restoreModelCooldownErrorModel(errPick, model)
			}
			if reservation.stalePolicy {
				requestBlocked = authRequestLimitBlock{}
				clear(dynamicallyLimited)
				continue
			}
			if errPick != nil {
				return nil, nil, "", preferAuthRequestLimitError(errPick, requestBlocked)
			}
			if selected != nil {
				selected = authFromListByID(available, selected.ID)
			}
			if selected == nil {
				return nil, nil, "", &Error{Code: "auth_not_found", Message: "selector returned unavailable auth"}
			}
		}
		if selected == nil {
			return nil, nil, "", preferAuthRequestLimitError(&Error{Code: "auth_not_found", Message: "selector returned no auth"}, requestBlocked)
		}
		if trackPin && len(pinPool) > 1 {
			reservation.chargeAcross(ctx, selectorProvider, model, selected, pinPool, pickAllowedForSelection)
		}
		if !reservation.acquire(selected) {
			if reservation.stalePolicy {
				requestBlocked = authRequestLimitBlock{}
				clear(dynamicallyLimited)
				continue
			}
			continue
		}
		providerKey := selected.ExecutionProvider()
		executor, okExecutor := executors[providerKey]
		if !okExecutor {
			return nil, nil, "", &Error{Code: "executor_not_found", Message: "executor not registered"}
		}
		authCopy := cloneSelectedAuth(selected)
		if !selected.indexAssigned {
			m.mu.Lock()
			if current := m.auths[authCopy.ID]; current != nil &&
				current.instanceID == selected.instanceID &&
				!current.indexAssigned {
				current.EnsureIndex()
				authCopy = current.Clone()
			}
			m.mu.Unlock()
		}
		return authCopy, executor, providerKey, nil
	}
}

func (m *Manager) pickNextMixedImmediate(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, pickAllowed ...func(*Auth) bool) (*Auth, ProviderExecutor, string, error) {
	if ctx != nil {
		if a, e, p, err, handled := m.pickWebImageAggregation(ctx, providers, model, opts, tried, pickAllowed); handled {
			return a, e, p, err
		}
	}
	ctx = cliproxyexecutor.WithResponseGuardRequest(m.WithRoutingPolicySnapshot(ctx))
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, "", ctx.Err()
	}
	var allowed func(*Auth) bool
	if len(pickAllowed) > 0 {
		allowed = pickAllowed[0]
	}
	allowed = clientKeyPriorityFilter(ctx, allowed)
	m.triggerDueChatGPTWebImageQuotaRefreshes(providers, model, opts, tried, allowed, false)
	if authenticatedModelTarget(ctx, opts) != "" || !m.useSchedulerFastPath(ctx) {
		if auth, executor, provider, errPick, handled := m.tryIndexedSession(ctx, providers, model, opts, tried, allowed); handled {
			return auth, executor, provider, errPick
		}
		auth, executor, provider, errPick := m.pickNextMixedLegacy(ctx, providers, model, opts, tried, allowed)
		if errPick != nil {
			errPick = m.preferChatGPTWebImageQuotaError(errPick, providers, model, opts, tried, allowed)
		}
		return auth, executor, provider, errPick
	}

	eligibleProviders := make([]string, 0, len(providers))
	seenProviders := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		providerKey := strings.TrimSpace(strings.ToLower(provider))
		if providerKey == "" {
			continue
		}
		if _, seen := seenProviders[providerKey]; seen {
			continue
		}
		if _, okExecutor := m.Executor(providerKey); !okExecutor {
			continue
		}
		seenProviders[providerKey] = struct{}{}
		eligibleProviders = append(eligibleProviders, providerKey)
	}
	if len(eligibleProviders) == 0 {
		return nil, nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	if m.routeAwareSelectionRequiredForProviders(eligibleProviders, model, tried) {
		auth, executor, selectedProvider, errPick := m.pickNextMixedLegacy(ctx, providers, model, opts, tried, allowed)
		if errPick != nil {
			errPick = m.preferChatGPTWebImageQuotaError(errPick, eligibleProviders, model, opts, tried, allowed)
		}
		return auth, executor, selectedProvider, errPick
	}

	selectionRuntime.fastPaths.Add(1)
	selected, providerKey, errPick := m.scheduler.pickMixed(ctx, eligibleProviders, model, opts, tried, allowed)
	if errPick != nil && model != "" && shouldRetrySchedulerPick(errPick) {
		if id := pinnedAuthIDFromMetadata(opts.Metadata); id != "" {
			m.RefreshSchedulerEntry(id)
		} else {
			m.refreshSchedulerRoute(eligibleProviders, model)
		}
		selected, providerKey, errPick = m.scheduler.pickMixed(ctx, eligibleProviders, model, opts, tried, allowed)
	}
	if errPick != nil {
		return nil, nil, "", m.preferChatGPTWebImageQuotaError(errPick, eligibleProviders, model, opts, tried, allowed)
	}
	if selected == nil {
		return nil, nil, "", &Error{Code: "auth_not_found", Message: "selector returned no auth"}
	}
	executor, okExecutor := m.Executor(providerKey)
	if !okExecutor {
		return nil, nil, "", &Error{Code: "executor_not_found", Message: "executor not registered"}
	}
	if !m.schedulerSelectionCurrent(selected, opts) {
		return m.pickNextMixedLegacy(ctx, providers, model, opts, tried, allowed)
	}
	authCopy := cloneSelectedAuth(selected)
	if !selected.indexAssigned {
		m.mu.Lock()
		if current := m.auths[authCopy.ID]; current != nil && !current.indexAssigned {
			current.EnsureIndex()
			authCopy = current.Clone()
		}
		m.mu.Unlock()
	}
	return authCopy, executor, providerKey, nil
}

func (m *Manager) pickNextMixedWithImageToolFallback(ctx context.Context, providers []string, model string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, tried map[string]struct{}, pickAllowed func(*Auth) bool) (*Auth, ProviderExecutor, string, error) {
	cfg := m.currentConfig()
	if !requestHasImageGenerationToolForFallback(req, opts) {
		return m.pickNextMixed(ctx, providers, model, opts, tried, pickAllowed)
	}
	m.triggerDueChatGPTWebImageQuotaRefreshes(providers, model, opts, tried, pickAllowed, true)
	now := time.Now()
	quotaAllowed := func(auth *Auth) bool {
		if pickAllowed != nil && !pickAllowed(auth) {
			return false
		}
		blocked, _ := chatGPTWebImageCapabilityUnavailable(auth, now)
		return !blocked
	}
	if !disabledImageGenerationToolFallbackEnabled(cfg) {
		auth, executor, provider, errPick := m.pickNextMixed(ctx, providers, model, opts, tried, quotaAllowed)
		if errPick != nil {
			errPick = m.preferChatGPTWebImageToolQuotaError(errPick, providers, model, opts, tried, pickAllowed)
		}
		return auth, executor, provider, errPick
	}
	explicitImageTool := requestExplicitlySelectsImageGenerationTool(req, opts)
	imageCapableAllowed := func(auth *Auth) bool {
		if !quotaAllowed(auth) {
			return false
		}
		if strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") {
			return chatGPTWebImageModelProjection(auth, m.selectionModelKeyForAuth(auth, model)) || explicitImageTool
		}
		if !isCodexProvider(auth, auth.Provider) {
			return false
		}
		return !AuthDisablesChatImageGeneration(cfg, auth, auth.Provider)
	}
	auth, executor, provider, errPick := m.pickNextMixed(ctx, providers, model, opts, tried, imageCapableAllowed)
	if errPick == nil {
		return auth, executor, provider, nil
	}
	if !shouldFallbackToDisabledImageGenerationToolAction(errPick) {
		return nil, nil, "", m.preferChatGPTWebImageToolQuotaError(errPick, providers, model, opts, tried, pickAllowed)
	}
	auth, executor, provider, errPick = m.pickNextMixed(ctx, providers, model, opts, tried, quotaAllowed)
	if errPick != nil {
		errPick = m.preferChatGPTWebImageToolQuotaError(errPick, providers, model, opts, tried, pickAllowed)
	}
	return auth, executor, provider, errPick
}

func disabledImageGenerationToolFallbackEnabled(cfg *internalconfig.Config) bool {
	return cfg != nil && cfg.DisabledImageGenerationToolFallback
}

func requestHasImageGenerationToolForFallback(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) bool {
	if opts.SourceFormat == sdktranslator.FormatCodexAlphaSearch {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(opts.SourceFormat.String()), "openai-image") || opts.SourceFormat.String() == "openai-speech" {
		return false
	}
	if executionModelOverrideFromMetadata(opts.Metadata) != "" {
		return false
	}
	payload := req.Payload
	if len(payload) == 0 {
		payload = opts.OriginalRequest
	}
	return PayloadMaySelectImageGenerationTool(payload) && !cliproxyexecutor.IsResponsesCompaction(payload, opts.Alt)
}

func requestExplicitlySelectsImageGenerationTool(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) bool {
	payload := req.Payload
	if len(payload) == 0 {
		payload = opts.OriginalRequest
	}
	return PayloadExplicitlySelectsImageGenerationTool(payload)
}

func shouldFallbackToDisabledImageGenerationToolAction(err error) bool {
	if err == nil || isModelCooldownError(err) {
		return false
	}
	var authErr *Error
	if !errors.As(err, &authErr) || authErr == nil {
		return false
	}
	return authErr.Code == "auth_unavailable" || authErr.Code == "auth_not_found"
}
