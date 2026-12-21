package auth

import (
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func (m *Manager) preferChatGPTWebImageToolQuotaError(
	err error,
	providers []string,
	model string,
	opts cliproxyexecutor.Options,
	tried map[string]struct{},
	pickAllowed func(*Auth) bool,
) error {
	if m == nil || !chatGPTWebImageSelectionErrorEligible(err) {
		return err
	}
	return m.preferChatGPTWebImageQuotaErrorForCandidates(err, providers, model, opts, tried, pickAllowed, true)
}

func (m *Manager) preferChatGPTWebImageQuotaErrorForCandidates(
	err error,
	providers []string,
	model string,
	opts cliproxyexecutor.Options,
	tried map[string]struct{},
	pickAllowed func(*Auth) bool,
	imageTool bool,
) error {
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		provider = strings.ToLower(strings.TrimSpace(provider))
		if provider != "" {
			providerSet[provider] = struct{}{}
		}
	}
	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	cfg := m.currentConfig()
	now := time.Now()
	confirmedExhaustedCount := 0
	rateLimitedCount := 0
	modelCooldownCount := 0
	var earliest time.Time
	refreshDue := false
	refreshInFlight := false
	preferOriginal := false
	blockedCandidates := make([]chatGPTWebImageCapabilityCandidate, 0)
	unblockedIndexEntries := make(map[string]string)

	authCandidates := m.readCredentials().imageQuotaCandidates(providerSet, pinnedAuthID, tried)
	for _, candidate := range authCandidates {
		if pickAllowed != nil && !pickAllowed(candidate) {
			continue
		}
		provider := strings.ToLower(strings.TrimSpace(candidate.Provider))
		if strings.TrimSpace(model) != "" && !m.authSupportsRouteModel(candidate, model) {
			continue
		}
		if candidate.Unavailable && strings.EqualFold(strings.TrimSpace(candidate.CooldownScope), cooldownScopeAuth) && candidate.NextRetryAfter.After(now) {
			preferOriginal = true
			continue
		}
		imageModels := ChatGPTWebImageModelIDs(candidate)
		if !imageTool &&
			(!strings.EqualFold(provider, chatgptwebauth.Provider) ||
				!chatGPTWebImageModelProjectionForModels(candidate, m.modelResolver().selectionModelKeyForAuth(candidate, model), imageModels)) {
			preferOriginal = true
			continue
		}
		capability := chatGPTWebImageCapabilityStateForAuthWithModels(candidate, now, imageModels)
		if capability.blocked {
			blockedCandidates = append(blockedCandidates, chatGPTWebImageCapabilityCandidate{
				authID:     candidate.ID,
				capability: capability,
			})
			continue
		}
		if strings.EqualFold(provider, chatgptwebauth.Provider) {
			unblockedIndexEntries[candidate.ID] = candidate.RuntimeInstanceID()
		}
		if !imageTool {
			preferOriginal = true
			continue
		}
		if isCodexProvider(candidate, candidate.Provider) {
			if !AuthDisablesChatImageGeneration(cfg, candidate, candidate.Provider) {
				preferOriginal = true
				continue
			}
			continue
		}
		preferOriginal = true
		continue
	}
	m.editCredentials().pruneChatGPTWebImageBlockedIndex(unblockedIndexEntries, now)
	if len(blockedCandidates) == 0 {
		return err
	}
	runtimeReader := m.chatGPTWebAccountInfoRuntimeStateReader()
	for _, candidate := range blockedCandidates {
		runtimeState := chatgptwebauth.AccountInfoAuthRuntimeState{}
		if runtimeReader != nil {
			runtimeState = runtimeReader.AccountInfoAuthState(candidate.authID)
		}
		capability := chatGPTWebImageCapabilityWithRuntimeState(candidate.capability, runtimeState, now)
		if capability.confirmedExhausted {
			confirmedExhaustedCount++
		}
		if capability.rateLimited {
			rateLimitedCount++
		}
		if capability.modelCooldown {
			modelCooldownCount++
		}
		if capability.nextRetryAt.After(now) &&
			(earliest.IsZero() || capability.nextRetryAt.Before(earliest)) {
			earliest = capability.nextRetryAt
		}
		if capability.refreshDue {
			refreshDue = true
		}
		if capability.refreshInFlight {
			refreshInFlight = true
		}
	}
	if preferOriginal {
		if refreshInFlight {
			return newChatGPTWebImageRateLimitError(time.Time{}, now)
		}
		return err
	}
	if rateLimitedCount > 0 || modelCooldownCount > 0 {
		if refreshInFlight {
			return newChatGPTWebImageRateLimitError(time.Time{}, now)
		}
		if refreshDue || earliest.IsZero() {
			return err
		}
		return newChatGPTWebImageRateLimitError(earliest, now)
	}
	refreshPending := refreshDue || refreshInFlight
	if refreshPending {
		earliest = time.Time{}
	}
	quotaErr := newChatGPTWebImageQuotaExhaustedError(earliest, now)
	quotaErr.refreshPending = refreshPending
	return quotaErr
}

// Borrow only membership and index data. Model checks, quota readers
// and caller filters run after the snapshot leaves the directory lock.
func (view credentialReader) imageQuotaCandidates(providerSet map[string]struct{}, pinnedAuthID string, tried map[string]struct{}) []*Auth {
	var authCandidates []*Auth
	view.guard.RLock()
	defer view.guard.RUnlock()
	candidateIDs := view.directory.quotaCandidatesLocked(providerSet, pinnedAuthID)
	for authID := range candidateIDs {
		candidate := view.directory.get(authID)
		if candidate == nil || candidate.Disabled || view.directory.sessionCleanupPendingLocked(candidate.ID) || !candidate.LifecycleSelectable() {
			continue
		}
		provider := strings.ToLower(strings.TrimSpace(candidate.Provider))
		if _, allowedProvider := providerSet[provider]; !allowedProvider {
			continue
		}
		if pinnedAuthID != "" && candidate.ID != pinnedAuthID {
			continue
		}
		if _, alreadyTried := tried[candidate.ID]; alreadyTried {
			continue
		}
		authCandidates = append(authCandidates, candidate.Clone())
	}
	return authCandidates
}

func (view credentialWriter) pruneChatGPTWebImageBlockedIndex(entries map[string]string, now time.Time) {
	if view.directory == nil || len(entries) == 0 {
		return
	}
	view.guard.Lock()
	defer view.guard.Unlock()
	view.directory.pruneImageBlocksLocked(entries, now)
}

func (d *credentialDirectory) pruneImageBlocksLocked(entries map[string]string, now time.Time) {
	for authID, instanceID := range entries {
		current := d.get(authID)
		if current == nil || current.RuntimeInstanceID() != instanceID {
			continue
		}
		if !chatGPTWebImageMayBeBlocked(current, now) {
			delete(d.indexes.images.blocked, authID)
		}
	}
}

func (m *Manager) triggerDueChatGPTWebImageQuotaRefreshes(
	providers []string,
	model string,
	opts cliproxyexecutor.Options,
	tried map[string]struct{},
	pickAllowed func(*Auth) bool,
	imageTool bool,
) {
	if m == nil {
		return
	}
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		provider = strings.ToLower(strings.TrimSpace(provider))
		if provider != "" {
			providerSet[provider] = struct{}{}
		}
	}
	if _, allowed := providerSet[chatgptwebauth.Provider]; !allowed {
		return
	}

	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	now := time.Now()
	writer := m.editCredentials()
	authCandidates := writer.claimDueChatGPTWebImageQuotaChecks(now, pinnedAuthID)
	if len(authCandidates) == 0 {
		return
	}
	trigger := m.chatGPTWebAccountInfoAutomaticRefreshTrigger()
	runtimeReader := m.chatGPTWebAccountInfoRuntimeStateReader()
	for _, candidate := range authCandidates {
		if _, alreadyTried := tried[candidate.ID]; alreadyTried {
			writer.requeueChatGPTWebImageQuotaCheck(candidate, now.Add(chatGPTWebQuotaTriggerRetryDelay))
			continue
		}
		if pickAllowed != nil && !pickAllowed(candidate) {
			writer.requeueChatGPTWebImageQuotaCheck(candidate, now.Add(chatGPTWebQuotaTriggerRetryDelay))
			continue
		}
		if strings.TrimSpace(model) != "" && !m.authSupportsRouteModel(candidate, model) {
			writer.requeueChatGPTWebImageQuotaCheck(candidate, now.Add(chatGPTWebQuotaTriggerRetryDelay))
			continue
		}
		if candidate.Unavailable &&
			strings.EqualFold(strings.TrimSpace(candidate.CooldownScope), cooldownScopeAuth) &&
			candidate.NextRetryAfter.After(now) {
			writer.requeueChatGPTWebImageQuotaCheck(candidate, candidate.NextRetryAfter)
			continue
		}
		imageModels := ChatGPTWebImageModelIDs(candidate)
		if !imageTool && !chatGPTWebImageModelProjectionForModels(candidate, m.modelResolver().selectionModelKeyForAuth(candidate, model), imageModels) {
			writer.requeueChatGPTWebImageQuotaCheck(candidate, now.Add(chatGPTWebQuotaTriggerRetryDelay))
			continue
		}
		capability := chatGPTWebImageCapabilityStateForAuthWithModels(candidate, now, imageModels)
		runtimeState := chatgptwebauth.AccountInfoAuthRuntimeState{}
		if runtimeReader != nil {
			runtimeState = runtimeReader.AccountInfoAuthState(candidate.ID)
		}
		capability = chatGPTWebImageCapabilityWithRuntimeState(
			capability,
			runtimeState,
			now,
		)
		if capability.refreshDue && trigger != nil {
			_ = trigger.TriggerAutomaticAccountInfoRefresh(candidate.ID)
			retryAt := now.Add(chatGPTWebQuotaTriggerRetryDelay)
			writer.requeueChatGPTWebImageQuotaCheck(candidate, retryAt)
			continue
		}
		if capability.refreshInFlight {
			retryAt := runtimeState.NextRefreshAt
			if !retryAt.After(now) {
				retryAt = now.Add(chatGPTWebQuotaTriggerRetryDelay)
			}
			writer.requeueChatGPTWebImageQuotaCheck(candidate, retryAt)
			continue
		}
		if capability.nextRetryAt.After(now) {
			writer.requeueChatGPTWebImageQuotaCheck(candidate, capability.nextRetryAt)
			continue
		}
		if capability.blocked {
			writer.requeueChatGPTWebImageQuotaCheck(candidate, now.Add(chatGPTWebQuotaTriggerRetryDelay))
		}
	}
}

func (m *Manager) chatGPTWebAccountInfoAutomaticRefreshTrigger() chatGPTWebAccountInfoAutomaticRefreshTrigger {
	if m == nil {
		return nil
	}
	registered, ok := m.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return nil
	}
	trigger, ok := registered.(chatGPTWebAccountInfoAutomaticRefreshTrigger)
	if !ok {
		return nil
	}
	return trigger
}

func (m *Manager) triggerChatGPTWebImageQuotaEvidenceRefresh(authID, authInstanceID string) {
	if m == nil || strings.TrimSpace(authID) == "" || strings.TrimSpace(authInstanceID) == "" {
		return
	}
	registered, ok := m.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return
	}
	trigger, ok := registered.(chatGPTWebAccountInfoQuotaEvidenceRefreshTrigger)
	if !ok {
		return
	}
	trigger.TriggerImageQuotaEvidenceAccountInfoRefresh(authID, authInstanceID)
}

func (m *Manager) chatGPTWebAccountInfoRuntimeStateReader() chatGPTWebAccountInfoRuntimeStateReader {
	if m == nil {
		return nil
	}
	registered, ok := m.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return nil
	}
	reader, ok := registered.(chatGPTWebAccountInfoRuntimeStateReader)
	if !ok {
		return nil
	}
	return reader
}

func (d *credentialDirectory) quotaCandidatesLocked(providers map[string]struct{}, pinned string) map[string]struct{} {
	if pinned != "" {
		return map[string]struct{}{pinned: {}}
	}
	ids := make(map[string]struct{})
	for provider := range providers {
		if provider != chatgptwebauth.Provider {
			for id := range d.indexes.providers.ids[provider] {
				ids[id] = struct{}{}
			}
			continue
		}
		for id, instance := range d.indexes.images.blocked {
			if a := d.records[id]; a != nil && a.RuntimeInstanceID() == instance {
				ids[id] = struct{}{}
			}
		}
	}
	return ids
}
