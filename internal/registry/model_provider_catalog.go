package registry

import (
	"slices"
	"strings"
	"time"
)

// ModelCatalogSnapshot keeps formatted models and capability lookup data from
// the same registry state. All fields are owned by the caller.
type ModelCatalogSnapshot struct {
	Models    []map[string]any
	Metadata  map[string]*ModelInfo
	Providers map[string][]string
}

// GetModelCatalogForClient keeps a targeted key's list and capabilities scoped
// to the selected credential, including its configured aliases and exclusions.
func (r *ModelRegistry) GetModelCatalogForClient(handlerType, clientID string) ModelCatalogSnapshot {
	catalog := ModelCatalogSnapshot{Models: []map[string]any{}, Metadata: map[string]*ModelInfo{}, Providers: map[string][]string{}}
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	provider := r.clientProviders[clientID]
	availability, now := r.availabilityLocked(), time.Now()
	for _, info := range r.clientModelInfos[clientID] {
		if info == nil || !availability.Available(clientID, info.ID, now) {
			continue
		}
		if model := r.convertModelToMap(info, handlerType); model != nil {
			catalog.Models = append(catalog.Models, model)
			catalog.Metadata[info.ID] = cloneModelInfo(info)
			catalog.Providers[info.ID] = []string{provider}
		}
	}
	return catalog
}

// CodexAttemptCatalog holds a published map that registration replaces as a unit.
type CodexAttemptCatalog struct{ infos map[string]*ModelInfo }

// CodexCatalogForAttempt pins only the selected credential before preparation callbacks.
func (r *ModelRegistry) CodexCatalogForAttempt(clientID string) *CodexAttemptCatalog {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	if r.clientProviders[clientID] != "codex" {
		return nil
	}
	return &CodexAttemptCatalog{infos: r.clientModelInfos[clientID]}
}

// Model returns a private copy, resolving route aliases against the upstream model.
func (s *CodexAttemptCatalog) Model(routeID, modelID string) *ModelInfo {
	if s == nil {
		return nil
	}
	infos := s.infos
	if info := infos[routeID]; info != nil && (routeID == modelID || strings.EqualFold(info.UpstreamID, modelID)) {
		return cloneModelInfo(info)
	}
	return cloneModelInfo(infos[modelID])
}

// Count independently declared capabilities, including legacy Ultra declarations.
// Registration maintains these totals so a catalog lookup needs no client scan.
type codexCatalogCapabilities struct {
	updates, persistent, ultra int
}

// SupportsCodexPersistent requires the native "disabled" effort to survive
// validation. Budget-only routes convert levels to token counts first, and
// "disabled" has no numeric equivalent.
func (m *ModelInfo) SupportsCodexPersistent() bool {
	if m == nil || m.Thinking == nil || !slices.Contains(m.Thinking.Modes, "persistent") {
		return false
	}
	return m.UserDefined || len(m.Thinking.Levels) > 0 || (m.Thinking.Min == 0 && m.Thinking.Max == 0)
}

func (c *codexCatalogCapabilities) add(model *ModelInfo, delta int) {
	if model.SupportConfigurationUpdate {
		c.updates += delta
	}
	if thinking := model.Thinking; thinking != nil {
		if model.SupportsCodexPersistent() {
			c.persistent += delta
		}
		if slices.Contains(thinking.Modes, "ultra") || slices.Contains(thinking.Levels, "ultra") {
			c.ultra += delta
		}
	}
}

// Only modify a catalog copy. Its metadata owner may itself be unavailable.
func (c codexCatalogCapabilities) apply(out *ModelInfo, count int) {
	out.SupportConfigurationUpdate = count > 0 && c.updates == count
	persistent := count > 0 && c.persistent == count
	ultra := count > 0 && c.ultra == count
	if out.Thinking == nil {
		if !persistent && !ultra {
			return
		}
		out.Thinking = &ThinkingSupport{}
	}
	thinking := out.Thinking
	thinking.Modes = slices.DeleteFunc(thinking.Modes, func(mode string) bool {
		return mode == "persistent" && !persistent || mode == "ultra" && !ultra
	})
	if !ultra {
		thinking.Levels = slices.DeleteFunc(thinking.Levels, func(level string) bool { return level == "ultra" })
	} else if !slices.Contains(thinking.Modes, "ultra") && !slices.Contains(thinking.Levels, "ultra") {
		thinking.Modes = append(thinking.Modes, "ultra")
	}
	if persistent && !slices.Contains(thinking.Modes, "persistent") {
		thinking.Modes = append(thinking.Modes, "persistent")
	}
}

// A shared Codex slug can only advertise capabilities common to eligible routes.
func (r *ModelRegistry) catalogModelLocked(reg *ModelRegistration, info *ModelInfo, providers []string) *ModelInfo {
	out := cloneModelInfo(info)
	if out == nil || len(providers) != 1 || providers[0] != "codex" {
		return out
	}
	count, capabilities := reg.Providers["codex"], reg.codexCapabilities
	for client, reason := range reg.SuspendedClients {
		if r.clientProviders[client] != "codex" || modelSuspensionIsQuotaOnly(reason) || modelSuspensionIsNotFound(reason) {
			continue
		}
		if model := r.clientModelInfos[client][info.ID]; model != nil {
			count--
			capabilities.add(model, -1)
		}
	}
	capabilities.apply(out, count)
	return out
}

// GetOpenAIModelCatalog captures the unrestricted catalog and capability
// metadata together, retaining the existing global metadata selection rules.
func (r *ModelRegistry) GetOpenAIModelCatalog() ModelCatalogSnapshot {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	now := time.Now()
	models, _ := r.buildAvailableModelsLocked("openai", now)
	catalog := ModelCatalogSnapshot{
		Models:    models,
		Metadata:  make(map[string]*ModelInfo, len(models)),
		Providers: make(map[string][]string, len(models)),
	}
	availability := r.availabilityLocked()
	for i, model := range models {
		id, _ := model["id"].(string)
		if registration := r.models[id]; registration != nil {
			reg := r.availableRegistrationLocked(id, registration, availability, now)
			catalog.Providers[id] = r.providersForRegistrationLocked(reg, now)
			info := reg.Info
			if ps := catalog.Providers[id]; len(ps) == 1 && ps[0] == "codex" && r.clientProviders[reg.infoClientID] != "codex" && reg.InfoByProvider["codex"] != nil {
				info = reg.InfoByProvider["codex"]
				catalog.Models[i] = r.convertModelToMap(info, "openai")
			}
			catalog.Metadata[id] = r.catalogModelLocked(reg, info, catalog.Providers[id])
		}
	}
	return catalog
}

// CodexClientModelInfo resolves SDK catalog entries that have no scoped snapshot.
func (r *ModelRegistry) CodexClientModelInfo(id string) *ModelInfo {
	info, _ := r.CodexClientModelRoute(id)
	return info
}

// CodexClientModelRoute resolves metadata and native eligibility in the same
// snapshot. Unregistered SDK entries retain the static template fallback.
func (r *ModelRegistry) CodexClientModelRoute(id string) (*ModelInfo, bool) {
	r.mutex.RLock()
	reg := r.models[id]
	if reg == nil {
		r.mutex.RUnlock()
		return LookupStaticModelInfo(id), true
	}
	defer r.mutex.RUnlock()
	now := time.Now()
	reg = r.availableRegistrationLocked(id, reg, r.availabilityLocked(), now)
	ps := r.providersForRegistrationLocked(reg, now)
	if len(ps) == 1 && ps[0] == "codex" {
		return r.catalogModelLocked(reg, reg.InfoByProvider["codex"], ps), true
	}
	info := cloneModelInfo(reg.Info)
	if info != nil {
		info.SupportConfigurationUpdate = false
	}
	return info, false
}

// GetAvailableModelsForProviders returns one catalog snapshot using only the
// allowed providers' metadata. An empty allowlist returns an empty catalog.
func (r *ModelRegistry) GetAvailableModelsForProviders(handlerType string, allowedProviders []string) []map[string]any {
	return r.GetModelCatalogForProviders(handlerType, allowedProviders).Models
}

// GetModelCatalogForProviders also snapshots the metadata needed to derive
// client capabilities without performing later unscoped registry lookups.
func (r *ModelRegistry) GetModelCatalogForProviders(handlerType string, allowedProviders []string) ModelCatalogSnapshot {
	allowed := make(map[string]struct{}, len(allowedProviders))
	for _, provider := range allowedProviders {
		if provider = strings.ToLower(strings.TrimSpace(provider)); provider != "" {
			allowed[provider] = struct{}{}
		}
	}
	catalog := ModelCatalogSnapshot{
		Models:    make([]map[string]any, 0),
		Metadata:  make(map[string]*ModelInfo),
		Providers: make(map[string][]string),
	}
	if len(allowed) == 0 {
		return catalog
	}

	r.mutex.RLock()
	defer r.mutex.RUnlock()
	now := time.Now()
	for id, registration := range r.models {
		if registration == nil {
			continue
		}
		registration = r.availableRegistrationLocked(id, registration, r.availabilityLocked(), now)
		var selected string
		var selectedCount int
		var providers []string
		for provider, count := range registration.Providers {
			if _, ok := allowed[provider]; !ok || registration.InfoByProvider[provider] == nil {
				continue
			}
			if !providerHasCatalogAvailability(registration, provider, count, r.clientProviders, now) {
				continue
			}
			providers = append(providers, provider)
			// Match GetModelProviders ordering without falling back to global metadata.
			if selected == "" || count > selectedCount || (count == selectedCount && provider < selected) {
				selected, selectedCount = provider, count
			}
		}
		if selected != "" {
			info := registration.InfoByProvider[selected]
			// Keep the original catalog record when its provider remains in scope.
			if registration.Info != nil {
				owner := r.clientProviders[registration.infoClientID]
				for _, provider := range providers {
					if provider == owner {
						info = registration.Info
						break
					}
				}
			}
			if model := r.convertModelToMap(info, handlerType); model != nil {
				catalog.Models = append(catalog.Models, model)
				catalog.Metadata[id] = r.catalogModelLocked(registration, info, providers)
				catalog.Providers[id] = providers
			}
		}
	}
	return catalog
}
