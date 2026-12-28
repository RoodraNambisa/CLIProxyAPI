package cliproxy

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

// registerModelsForAuth (re)binds provider models in the service registry using the core auth ID as client identifier.
func (s *Service) registerModelsForAuth(a *coreauth.Auth) {
	s.registerModelsForAuthWithState(a, false)
}

func (s *Service) registerModelsForAuthPreservingState(a *coreauth.Auth) {
	s.registerModelsForAuthWithState(a, true)
}

func (s *Service) registerModelsForAuthWithState(a *coreauth.Auth, preserveTransientState bool) {
	if a == nil || a.ID == "" {
		return
	}
	if a.Disabled {
		s.modelDirectory().UnregisterClient(a.ID)
		return
	}
	authKind := strings.ToLower(strings.TrimSpace(a.Attributes["auth_kind"]))
	if authKind == "" {
		if kind, _ := a.AccountInfo(); strings.EqualFold(kind, "api_key") {
			authKind = "apikey"
		}
	}
	// Unregister legacy client ID (if present) to avoid double counting
	if a.Runtime != nil {
		if idGetter, ok := a.Runtime.(interface{ GetClientID() string }); ok {
			if rid := idGetter.GetClientID(); rid != "" && rid != a.ID {
				s.modelDirectory().UnregisterClient(rid)
			}
		}
	}
	provider := strings.ToLower(strings.TrimSpace(a.Provider))
	compatProviderKey, compatDisplayName, compatDetected := openAICompatInfoFromAuth(a)
	if compatDetected {
		provider = "openai-compatibility"
	}
	excluded := s.oauthExcludedModels(provider, authKind)
	// The synthesizer pre-merges per-account and global exclusions into the "excluded_models" attribute.
	// If this attribute is present, it represents the complete list of exclusions and overrides the global config.
	if a.Attributes != nil {
		if val, ok := a.Attributes["excluded_models"]; ok && strings.TrimSpace(val) != "" {
			excluded = strings.Split(val, ",")
		}
	}
	aliases := effectiveAliases(s.cfg, a, coreauth.OAuthModelAliasChannel(provider, authKind))
	var models []*ModelInfo
	switch provider {
	case "gemini":
		models = registry.GetGeminiModels()
		if entry := s.resolveConfigGeminiKey(a); entry != nil {
			if len(entry.Models) > 0 {
				models = buildGeminiConfigModels(entry)
			}
			if authKind == "apikey" {
				excluded = entry.ExcludedModels
			}
		}
		models = applyExcludedModels(models, excluded)
	case "google-ultra":
		if !googleultra.IsConfigured(s.currentConfig()) {
			s.modelDirectory().UnregisterClient(a.ID)
			return
		}
		models = applyExcludedModels(registry.GetGoogleUltraModels(), excluded)
	case "gemini-interactions":
		models = registry.GetGeminiModels()
		if entry := s.resolveConfigInteractionsKey(a); entry != nil {
			if len(entry.Models) > 0 {
				models = buildGeminiConfigModels(entry)
			}
			if authKind == "apikey" {
				excluded = entry.ExcludedModels
			}
		}
		models = applyExcludedModels(models, excluded)
	case "vertex":
		// Vertex AI Gemini supports the same model identifiers as Gemini.
		models = includeLegacyAliases(registry.GetGeminiVertexModels(), aliases, provider, "")
		if entry := s.resolveConfigVertexCompatKey(a); entry != nil {
			if len(entry.Models) > 0 {
				models = buildVertexCompatConfigModels(entry)
			}
			if authKind == "apikey" {
				excluded = entry.ExcludedModels
			}
		}
		models = applyExcludedModels(models, excluded)
	case "aistudio":
		models = registry.GetAIStudioModels()
		models = applyExcludedModels(models, excluded)
	case "antigravity":
		models = includeLegacyAliases(registry.GetAntigravityModels(), aliases, provider, "")
		hints := antigravityModelCapabilityHints{}
		if cached, ok := s.antigravityModelCapabilities.Load(a.ID); ok {
			if entry, okEntry := cached.(*antigravityModelCapabilityCacheEntry); okEntry && entry != nil &&
				entry.RuntimeInstanceID == a.RuntimeInstanceID() {
				hints = entry.Hints
			} else if okEntry && entry != nil {
				s.antigravityModelCapabilities.CompareAndDelete(a.ID, entry)
			}
		}
		models = applyAntigravityFetchedModelCapabilities(models, hints)
		models = applyExcludedModels(models, excluded)
	case "claude":
		models = registry.GetClaudeModels()
		if entry := s.resolveConfigClaudeKey(a); entry != nil {
			if len(entry.Models) > 0 {
				models = buildClaudeConfigModels(entry)
			}
			if authKind == "apikey" {
				excluded = entry.ExcludedModels
			}
		}
		models = applyExcludedModels(models, excluded)
	case "codex":
		models = s.codexRegistrationModels(a, authKind, excluded, aliases)
	case "copilot":
		models = applyExcludedModels(copilotAccountModels(a), excluded)
	case "devin":
		models = applyExcludedModels(registry.DevinPublicModels(), excluded)
	case "kimi":
		models = registry.GetKimiModels()
		models = applyExcludedModels(models, excluded)
	case "meta":
		models = registry.GetMetaModels()
		if authKind == "apikey" && s.cfg != nil {
			entry := managedAPIConfig[config.MetaKey](s.cfg, a)
			if entry == nil {
				for i := range s.cfg.MetaKey {
					k := &s.cfg.MetaKey[i]
					if k.APIKey == a.Attributes["api_key"] && (k.BaseURL == a.Attributes["base_url"] || k.BaseURL == "") {
						entry = k
						break
					}
				}
			}
			if entry != nil {
				if len(entry.Models) > 0 {
					models = buildConfigModels(entry.Models, "meta", "meta")
				}
				excluded = entry.ExcludedModels
			}
		}
		models = applyExcludedModels(models, excluded)
	case "xai":
		models = executorhelps.XAIMergedModelsForAuth(a, s.cfg)
		if entry := s.resolveConfigXAIKey(a); entry != nil {
			if len(entry.Models) > 0 {
				models = buildConfigModels(entry.Models, "xai", "xai")
			}
			if authKind == "apikey" {
				excluded = entry.ExcludedModels
			}
		}
		models = applyExcludedModels(models, excluded)
	case "chatgpt-web":
		if !a.LifecycleSelectable() {
			models = nil
			break
		}
		models = s.chatGPTWebModelsForAuth(a)
		models = applyExcludedModels(models, excluded)
	default:
		if s.registerCompatibilityCatalog(a, provider, compatProviderKey, compatDisplayName, compatDetected, preserveTransientState) {
			return
		}
		if declared := s.customModels[provider]; len(declared) > 0 &&
			a.Status != coreauth.StatusDisabled && a.LifecycleSelectable() && s.coreManager.HasExplicitExecutor(provider) {
			models = applyExcludedModels(declared, excluded)
		}
	}
	models = filterSelectedAPIModels(a, models)
	models = applyOAuthAliasEntries(aliases, models)
	models = applyOAuthSettings(s.cfg, provider, authKind, models)
	if len(models) > 0 {
		key := provider
		if key == "" {
			key = strings.ToLower(strings.TrimSpace(a.Provider))
		}
		s.registerRoutingCatalog(a, key, models, preserveTransientState)
		return
	}

	s.modelDirectory().UnregisterClient(a.ID)
}

func (s *Service) codexRegistrationModels(a *coreauth.Auth, authKind string, excluded []string, aliases []config.OAuthModelAlias) []*ModelInfo {
	codexPlanType := codexPlanTypeForRegistration(a)
	models := codexModelsForPlan(codexPlanType)
	if entry := s.resolveConfigCodexKey(a); entry != nil {
		if len(entry.Models) > 0 {
			models = buildCodexConfigModels(entry)
		}
		if authKind == "apikey" {
			excluded = entry.ExcludedModels
		}
	}
	if authKind == "apikey" {
		// Project Live accepts only the canonical name. Do not advertise
		// controls for OAuth or unconfigured realtime transports on API keys.
		models = slices.DeleteFunc(models, func(model *ModelInfo) bool {
			if model == nil || !registry.IsCodexRealtimeModel(modelInfoUpstreamID(model)) {
				return false
			}
			return model.ID != modelInfoUpstreamID(model) || !coreauth.CodexProjectModelEnabled(s.cfg, a, model.ID)
		})
	} else {
		if codexLiveEnabled(s.cfg) && coreauth.SupportsCodexLive(a) {
			models = upsertModelInfos(models, registry.GetCodexRealtimeModels())
		}
		models = includeLegacyAliases(models, aliases, "codex", codexPlanType)
		models = removeCodexCustomModelOverrides(models, s.cfg)
		models = upsertModelInfos(models, codexCustomModelInfosForPlan(s.cfg, codexPlanType))
	}
	allowImageModel := codexPlanAllowsImageModel(codexPlanType)
	if strings.EqualFold(codexPlanType, "free") && freePlanImageModelEnabled(s.cfg) {
		allowImageModel = true
	}
	if allowImageModel {
		models = upsertModelInfos(models, codexDynamicImageModelInfos(s.cfg))
	}
	return applyExcludedModels(models, excluded)
}

// registerCompatibilityCatalog reports whether it owns registration for this credential.
func (s *Service) registerCompatibilityCatalog(a *coreauth.Auth, provider, compatProviderKey, compatDisplayName string, compatDetected, preserveTransientState bool) bool {
	// Handle OpenAI-compatibility providers by name using config
	if s.cfg != nil {
		providerKey := provider
		compatName := strings.TrimSpace(a.Provider)
		isCompatAuth := false
		if compatDetected {
			if compatProviderKey != "" {
				providerKey = compatProviderKey
			}
			if compatDisplayName != "" {
				compatName = compatDisplayName
			}
			isCompatAuth = true
		}
		if strings.EqualFold(providerKey, "openai-compatibility") {
			isCompatAuth = true
			if a.Attributes != nil {
				if v := strings.TrimSpace(a.Attributes["compat_name"]); v != "" {
					compatName = v
				}
				if v := strings.TrimSpace(a.Attributes["provider_key"]); v != "" {
					providerKey = strings.ToLower(v)
					isCompatAuth = true
				}
			}
			if providerKey == "openai-compatibility" && compatName != "" {
				providerKey = strings.ToLower(compatName)
			}
		} else if a.Attributes != nil {
			if v := strings.TrimSpace(a.Attributes["compat_name"]); v != "" {
				compatName = v
				isCompatAuth = true
			}
			if v := strings.TrimSpace(a.Attributes["provider_key"]); v != "" {
				providerKey = strings.ToLower(v)
				isCompatAuth = true
			}
		}
		candidates := s.cfg.OpenAICompatibility
		managedCandidate := false
		if ref, ok := s.cfg.APICredentialByID(a.Attributes["config_id"]); ok && ref.Parent != nil {
			effective := ref.Parent
			if key, ok := ref.Value.(*internalconfig.OpenAICompatibilityAPIKey); ok {
				effective = internalconfig.EffectiveOpenAIEntry(ref.Parent, key)
			}
			candidates = []config.OpenAICompatibility{*effective}
			managedCandidate = true
		}
		for i := range candidates {
			compat := &candidates[i]
			if !managedCandidate {
				compat = internalconfig.EffectiveOpenAIKey(compat, a.Attributes["config_id"], a.Attributes["api_key"])
			}
			if strings.EqualFold(compat.Name, compatName) {
				// A disabled entry still owns the name. Look for another
				// active match without falling back to a host declaration.
				isCompatAuth = true
				if compat.Disabled {
					continue
				}
				// Convert compatibility models to registry models
				ms := make([]*ModelInfo, 0, len(compat.Models))
				for j := range compat.Models {
					m := compat.Models[j]
					// Use alias as model ID, fallback to name if alias is empty
					modelID := m.Alias
					if modelID == "" {
						modelID = m.Name
					}
					displayName := strings.TrimSpace(m.DisplayName)
					if displayName == "" {
						displayName = modelID
					}
					thinking := m.Thinking
					if thinking == nil {
						thinking = &registry.ThinkingSupport{Levels: []string{"low", "medium", "high"}}
					}
					info := &ModelInfo{
						ID:          modelID,
						UpstreamID:  strings.TrimSpace(m.Name),
						Object:      "model",
						Created:     time.Now().Unix(),
						OwnedBy:     compat.Name,
						Type:        "openai-compatibility",
						DisplayName: displayName,
						UserDefined: false,
						Thinking:    thinking,
					}
					applyConfiguredModelCatalogMetadata(info, m)
					ms = append(ms, info)
				}
				// Register and return true
				if len(ms) > 0 {
					if providerKey == "" {
						providerKey = "openai-compatibility"
					}
					s.registerRoutingCatalog(a, providerKey, ms, preserveTransientState)
				} else {
					// Ensure stale registrations are cleared when model list becomes empty.
					s.modelDirectory().UnregisterClient(a.ID)
				}
				return true
			}
		}
		if isCompatAuth {
			// No matching provider found or models removed entirely; drop any prior registration.
			s.modelDirectory().UnregisterClient(a.ID)
			return true
		}
	}
	return false
}

// Preserve just the IDs excluded in the last credential-specific step. Earlier
// provider and channel filters remain authoritative after a priority change.
func (s *Service) registerRoutingCatalog(a *coreauth.Auth, provider string, models []*ModelInfo, preserve bool) {
	allowed := applyAuthModelExclusions(s.cfg, a, provider, models)
	force := s.cfg != nil && s.cfg.ForceModelPrefix
	visible := applyModelPrefixes(allowed, a.Prefix, force)
	if provider == "codex" && a.Attributes["config_kind"] == "codex" && a.Prefix != "" {
		// The project session envelope has no prefix field. Never expose a
		// generated prefixed route that the project endpoint cannot accept.
		visible = slices.DeleteFunc(visible, func(model *ModelInfo) bool {
			return model != nil && coreauth.IsProjectLiveModel(model.UpstreamID) && model.ID != model.UpstreamID
		})
	}
	if len(allowed) == len(models) {
		s.registerResolvedModelsForAuthWithState(a, provider, visible, preserve)
		return
	}
	// applyAuthModelExclusions preserves pointer order; no per-model index is needed.
	hidden := make([]*ModelInfo, 0, len(models)-len(allowed))
	for _, model := range models {
		if len(allowed) > 0 && allowed[0] == model {
			allowed = allowed[1:]
			continue
		}
		if model != nil {
			hidden = append(hidden, model)
		}
	}
	s.modelDirectory().RegisterFilteredClient(a.ID, provider, visible, applyModelPrefixes(hidden, a.Prefix, force), preserve)
}

// refreshModelRegistrationForAuth re-applies the latest model registration for
// one auth and reconciles any concurrent auth changes that race with the
// refresh. Callers are expected to pre-filter provider membership.
//
// Re-registration is deliberate: registry cooldown/suspension state is treated
// as part of the previous registration snapshot and is cleared when the auth is
// rebound to the refreshed model catalog.
func (s *Service) refreshModelRegistrationForAuth(current *coreauth.Auth) bool {
	if s == nil || s.coreManager == nil || current == nil || current.ID == "" {
		return false
	}

	if !current.Disabled {
		s.ensureExecutorsForAuth(current)
	}
	s.registerModelsForAuth(current)
	s.coreManager.ReconcileRegistryModelStates(context.Background(), current.ID)

	latest, ok := s.latestAuthForModelRegistration(current.ID)
	if !ok || latest.Disabled {
		s.modelDirectory().UnregisterClient(current.ID)
		s.coreManager.RefreshSchedulerEntry(current.ID)
		return false
	}

	// Re-apply the latest auth snapshot so concurrent auth updates cannot leave
	// stale model registrations behind. This may duplicate registration work when
	// no auth fields changed, but keeps the refresh path simple and correct.
	s.ensureExecutorsForAuth(latest)
	s.registerModelsForAuth(latest)
	s.coreManager.ReconcileRegistryModelStates(context.Background(), latest.ID)
	s.coreManager.RefreshSchedulerEntry(current.ID)
	return true
}

// latestAuthForModelRegistration returns the latest auth snapshot regardless of
// provider membership. Callers use this after a registration attempt to restore
// the registration belonging to the current owner of the client ID.
func (s *Service) latestAuthForModelRegistration(authID string) (*coreauth.Auth, bool) {
	if s == nil || s.coreManager == nil || authID == "" {
		return nil, false
	}
	auth, ok := s.coreManager.GetByID(authID)
	if !ok || auth == nil || auth.ID == "" {
		return nil, false
	}
	return auth, true
}
