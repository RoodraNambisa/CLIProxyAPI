package auth

import (
	"sort"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// upsertAuthLocked updates one auth in-place while the scheduler mutex is held.
func (s *authScheduler) upsertAuthLocked(auth *Auth, now time.Time, refreshSupportedModels bool) {
	if auth == nil {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	providerKey := strings.ToLower(strings.TrimSpace(auth.Provider))
	_, blocked := s.blockedAuths[authID]
	if blocked || s.requestRefreshBlocks[authID] > 0 {
		s.removeAuthLocked(authID)
		return
	}
	if authID == "" || providerKey == "" || auth.Disabled {
		s.removeAuthLocked(authID)
		return
	}
	var preservedModelSet map[string]struct{}
	preservedSupportedModels := false
	if previousProvider := s.authProviders[authID]; previousProvider != "" {
		if previousState := s.providers[previousProvider]; previousState != nil {
			previousState.mu.Lock()
			if existing := previousState.auths[authID]; existing != nil {
				s.recordProviderMapping(existing.auth, -1)
				preservedModelSet = existing.supportedModelSet
				preservedSupportedModels = true
			}
			if previousProvider != providerKey {
				previousState.removeAuthLocked(authID)
			}
			previousState.mu.Unlock()
		}
	}
	s.recordProviderMapping(auth, 1)
	s.authProviders[authID] = providerKey
	providerState := s.ensureProviderLocked(providerKey)
	providerState.mu.Lock()
	defer providerState.mu.Unlock()
	if !preservedSupportedModels {
		if existing := providerState.auths[authID]; existing != nil {
			preservedModelSet = existing.supportedModelSet
			preservedSupportedModels = true
		}
	}
	supportedModelSet := preservedModelSet
	if refreshSupportedModels || !preservedSupportedModels {
		supportedModelSet = supportedModelSetForAuth(authID)
	}
	meta := buildScheduledAuthMetaWithSupportedModels(auth, supportedModelSet)
	providerState.upsertAuthLocked(meta, now)
}

// removeAuthLocked removes one auth from the scheduler while the scheduler mutex is held.
func (s *authScheduler) removeAuthLocked(authID string) {
	if authID == "" {
		return
	}
	if providerKey := s.authProviders[authID]; providerKey != "" {
		if providerState := s.providers[providerKey]; providerState != nil {
			providerState.mu.Lock()
			if previous := providerState.auths[authID]; previous != nil {
				s.recordProviderMapping(previous.auth, -1)
			}
			providerState.removeAuthLocked(authID)
			providerState.mu.Unlock()
		}
		delete(s.authProviders, authID)
	}
}

// ensureProviderLocked returns the provider scheduler for providerKey, creating it when needed.
func (s *authScheduler) ensureProviderLocked(providerKey string) *providerScheduler {
	if s.providers == nil {
		s.providers = make(map[string]*providerScheduler)
	}
	providerState := s.providers[providerKey]
	if providerState == nil {
		providerState = &providerScheduler{
			providerKey: providerKey,
			auths:       make(map[string]*scheduledAuthMeta),
			modelShards: make(map[string]*modelScheduler),
		}
		s.providers[providerKey] = providerState
	}
	return providerState
}

func lockProviderSchedulers(providerStates map[string]*providerScheduler) []*providerScheduler {
	if len(providerStates) == 0 {
		return nil
	}
	ordered := make([]*providerScheduler, 0, len(providerStates))
	for _, providerState := range providerStates {
		if providerState != nil {
			ordered = append(ordered, providerState)
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].providerKey < ordered[j].providerKey
	})
	for _, providerState := range ordered {
		providerState.mu.Lock()
	}
	return ordered
}

func unlockProviderSchedulers(providerStates []*providerScheduler) {
	for index := len(providerStates) - 1; index >= 0; index-- {
		providerStates[index].mu.Unlock()
	}
}

// buildScheduledAuthMeta extracts the scheduling metadata needed for shard bookkeeping.
func buildScheduledAuthMeta(auth *Auth) *scheduledAuthMeta {
	return buildScheduledAuthMetaWithSupportedModels(auth, supportedModelSetForAuth(auth.ID))
}

func buildScheduledAuthMetaWithSupportedModels(auth *Auth, supportedModelSet map[string]struct{}) *scheduledAuthMeta {
	providerKey := strings.ToLower(strings.TrimSpace(auth.Provider))
	expires, hasExpiry := routingAccessTokenExpiration(auth)
	return &scheduledAuthMeta{
		auth:                 auth,
		providerKey:          providerKey,
		priority:             authPriority(auth),
		websocketEnabled:     authWebsocketsEnabled(auth),
		supportedModelSet:    supportedModelSet,
		accessTokenExpiresAt: expires,
		hasAccessTokenExpiry: hasExpiry,
		uploadCooldownUntil:  ChatGPTWebUploadCooldownUntil(auth),
	}
}

// supportedModelSetForAuth snapshots the registry models currently registered for an auth.
func supportedModelSetForAuth(authID string) map[string]struct{} {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return nil
	}
	models := registry.GetGlobalRegistry().GetModelsForClient(authID)
	if len(models) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(models))
	for _, model := range models {
		if model == nil {
			continue
		}
		modelKey := canonicalModelKey(model.ID)
		if modelKey == "" {
			continue
		}
		set[modelKey] = struct{}{}
	}
	return set
}

// upsertAuthLocked updates every existing model shard that can reference the auth metadata.
func (p *providerScheduler) upsertAuthLocked(meta *scheduledAuthMeta, now time.Time) {
	if p == nil || meta == nil || meta.auth == nil {
		return
	}
	added := p.auths[meta.auth.ID] == nil
	p.auths[meta.auth.ID] = meta
	for _, shard := range p.modelShards {
		if shard == nil {
			continue
		}
		if !meta.supportsModel(shard.modelKey) {
			if (added || shard.entries[meta.auth.ID] != nil) && shard.sessionCatalogVersion != 0 && registry.GetGlobalRegistry().ClientSupportsModel(meta.auth.ID, shard.modelKey) {
				shard.sessionCatalogVersion = 0
			}
			shard.removeEntryLocked(meta.auth.ID)
			continue
		}
		shard.upsertEntryLocked(meta, now)
	}
}

// removeAuthLocked removes an auth from all model shards owned by the provider scheduler.
func (p *providerScheduler) removeAuthLocked(authID string) {
	if p == nil || authID == "" {
		return
	}
	delete(p.auths, authID)
	for _, shard := range p.modelShards {
		if shard != nil {
			shard.removeEntryLocked(authID)
		}
	}
}

// ensureModelLocked returns the shard for modelKey, building it lazily from provider auths.
func (p *providerScheduler) ensureModelLocked(modelKey string, now time.Time, upload ...bool) *modelScheduler {
	if p == nil {
		return nil
	}
	modelKey = canonicalModelKey(modelKey)
	requiresUpload := p.providerKey == "chatgpt-web" && len(upload) > 0 && upload[0]
	shardKey := modelKey
	if requiresUpload {
		shardKey = "\x00upload:" + modelKey
	}
	if shard, ok := p.modelShards[shardKey]; ok && shard != nil {
		shard.promoteExpiredLocked(now)
		return shard
	}
	shard := &modelScheduler{
		modelKey:        modelKey,
		requiresUpload:  requiresUpload,
		entries:         make(map[string]*scheduledAuth),
		readyByPriority: make(map[int]*readyBucket),
	}
	for _, meta := range p.auths {
		if meta == nil || !meta.supportsModel(modelKey) {
			continue
		}
		if entry := buildScheduledAuth(meta, modelKey, now, requiresUpload); entry != nil && entry.auth != nil {
			shard.entries[entry.auth.ID] = entry
		}
	}
	if len(shard.entries) > 0 {
		shard.rebuildIndexesLocked()
	}
	p.modelShards[shardKey] = shard
	return shard
}

// supportsModel reports whether the auth metadata currently supports modelKey.
func (m *scheduledAuthMeta) supportsModel(modelKey string) bool {
	modelKey = canonicalModelKey(modelKey)
	if modelKey == "" {
		return true
	}
	if len(m.supportedModelSet) == 0 {
		return false
	}
	_, ok := m.supportedModelSet[modelKey]
	return ok
}
