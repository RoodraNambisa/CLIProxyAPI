package auth

import (
	"context"
	"errors"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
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

func (m modelLookup) routeAwareSelectionRequired(auth *Auth, routeModel string) bool {
	if auth == nil || strings.TrimSpace(routeModel) == "" {
		return false
	}
	return m.selectionModelKeyForAuth(auth, routeModel) != canonicalModelKey(routeModel)
}

func (m *Manager) routeAwareSelectionRequiredForProviders(providers []string, routeModel string, tried map[string]struct{}) bool {
	if m == nil || strings.TrimSpace(routeModel) == "" {
		return false
	}
	return m.readCredentials().requiresAliasSelection(m.modelResolver().modelLookup, providers, routeModel, tried)
}

func (v credentialReader) requiresAliasSelection(routes modelLookup, providers []string, routeModel string, tried map[string]struct{}) bool {
	if strings.TrimSpace(routeModel) == "" {
		return false
	}
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		provider = strings.ToLower(strings.TrimSpace(provider))
		if provider == "" {
			continue
		}
		providerSet[provider] = struct{}{}
		if routes.oauthModelAliasMayRewrite(provider, routeModel) {
			return true
		}
	}
	if len(providerSet) == 0 {
		return false
	}
	v.guard.RLock()
	defer v.guard.RUnlock()
	for provider := range providerSet {
		if index := v.directory.retryAggregate(provider); index != nil && len(index.aliases) > 0 {
			_, candidates := modelAliasLookupCandidates(routeModel)
			for _, key := range candidates {
				if index.aliases[strings.ToLower(strings.TrimSpace(key))] > 0 {
					return true
				}
			}
		}
		for id := range v.directory.prefixedIDs(provider) {
			candidate := v.directory.get(id)
			if candidate == nil || candidate.Disabled || v.directory.selectionBlockedLocked(id) {
				continue
			}
			if _, used := tried[id]; used {
				continue
			}
			if routes.routeAwareSelectionRequired(candidate, routeModel) {
				return true
			}
		}
	}
	return false
}

func (m *Manager) pickNextLegacy(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}) (*Auth, ProviderExecutor, error) {
	m.selectionCounters().compatibilityPaths.Add(1)
	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	trackPin := m.trackWeightedSessionPin(ctx, pinnedAuthID)

	m.mu.RLock()
	executor := m.executors.lookup(provider)
	if executor == nil {
		m.mu.RUnlock()
		return nil, nil, &Error{Code: "executor_not_found", Message: "executor not registered"}
	}
	route := legacyRoute{provider: provider, model: model, opts: opts, tried: tried, pin: pinnedAuthID, trackPin: trackPin}
	selection := m.compatibilitySelection(ctx)
	candidates := m.legacyCandidatesLocked(ctx, &route, nil)
	m.mu.RUnlock()
	selected, err := selection.selectLegacyCandidate(ctx, candidates, &route)
	if err != nil {
		return nil, nil, err
	}
	return m.copySelectedAuth(selected), executor, nil
}

func (m *Manager) pickNextImmediate(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}) (*Auth, ProviderExecutor, error) {
	ctx = cliproxyexecutor.WithResponseGuardRequest(m.WithRoutingPolicySnapshot(ctx))
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	allowed := clientKeyPriorityFilter(ctx, nil)
	m.triggerDueChatGPTWebImageQuotaRefreshes([]string{provider}, model, opts, tried, allowed, false)
	if authenticatedModelTarget(ctx, opts) != "" || !m.useSchedulerFastPath(ctx) || m.routeAwareSelectionRequiredForProviders([]string{provider}, model, tried) {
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
	m.selectionCounters().fastPaths.Add(1)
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
	authCopy := m.copySelectedAuth(selected)
	return authCopy, executor, nil
}

func (m *Manager) pickNextMixedLegacy(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, pickAllowed func(*Auth) bool) (*Auth, ProviderExecutor, string, error) {
	return m.pickMixedWithPin(ctx, providers, model, opts, tried, pickAllowed, pinnedAuthIDFromMetadata(opts.Metadata))
}

// A queue pin is local to selection. It must not become a caller-supplied
// credential target or change the metadata used by later attempts.
func (m *Manager) pickMixedWithPin(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, pickAllowed func(*Auth) bool, pinnedAuthID string) (*Auth, ProviderExecutor, string, error) {
	m.selectionCounters().compatibilityPaths.Add(1)
	trackPin := m.trackWeightedSessionPin(ctx, pinnedAuthID)

	providerSet := make(map[string]ProviderExecutor, len(providers))
	for _, provider := range providers {
		p := strings.TrimSpace(strings.ToLower(provider))
		if p == "" {
			continue
		}
		providerSet[p] = nil
	}
	if len(providerSet) == 0 {
		return nil, nil, "", &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}

	route := legacyRoute{provider: "mixed", model: model, opts: opts, tried: tried, allowed: pickAllowed, pin: pinnedAuthID, trackPin: trackPin, video: videoRoute(opts)}
	m.mu.RLock()
	bindings := m.executors.snapshot()
	for key := range providerSet {
		if len(providerSet) == 1 {
			route.provider = key
		}
		providerSet[key] = bindings[key]
	}
	selection := m.compatibilitySelection(ctx)
	candidates := m.legacyCandidatesLocked(ctx, &route, providerSet)
	m.mu.RUnlock()
	selected, err := selection.selectLegacyCandidate(ctx, candidates, &route)
	if err != nil {
		return nil, nil, "", err
	}
	provider := selected.ExecutionProvider()
	executor := providerSet[provider]
	if executor == nil {
		return nil, nil, "", &Error{Code: "executor_not_found", Message: "executor not registered"}
	}
	return m.copySelectedAuth(selected), executor, provider, nil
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

	m.selectionCounters().fastPaths.Add(1)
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
	authCopy := m.copySelectedAuth(selected)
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
			return chatGPTWebImageModelProjection(auth, m.modelResolver().selectionModelKeyForAuth(auth, model)) || explicitImageTool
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
