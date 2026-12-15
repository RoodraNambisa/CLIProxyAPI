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
	discrete                   int
	efforts                    [len(codexUltraEfforts)]int
}

// The client resolves Ultra to an ordinary preset. Never count picker modes,
// dynamic budgets or unknown levels as wire efforts.
var codexUltraEfforts = [...]string{"none", "minimal", "low", "medium", "high", "xhigh", "max"}

// AllowsCodexUltraEffort checks one ordinary preset from the rendered catalog.
// Routes without discrete declarations retain their template's choices.
func (m *ModelInfo) AllowsCodexUltraEffort(effort string) bool {
	i := slices.Index(codexUltraEfforts[:], effort)
	return m != nil && i >= 0 && m.codexUltraExcluded&(1<<i) == 0
}

// SupportsCodexPersistent is independent of numeric budgets and dynamic effort.
func (m *ModelInfo) SupportsCodexPersistent() bool {
	return m != nil && m.Thinking != nil && slices.Contains(m.Thinking.Modes, "persistent")
}

func (c *codexCatalogCapabilities) add(model *ModelInfo, delta int) {
	if model.SupportConfigurationUpdate {
		c.updates += delta
	}
	if model.SupportsCodexPersistent() {
		c.persistent += delta
	}
	thinking := model.Thinking
	if thinking == nil || !(slices.Contains(thinking.Modes, "ultra") || slices.Contains(thinking.Levels, "ultra")) {
		return
	}
	c.ultra += delta
	if len(thinking.Levels) == 0 {
		return
	}
	c.discrete += delta
	var seen uint8
	for _, level := range thinking.Levels {
		i := slices.Index(codexUltraEfforts[:], strings.ToLower(strings.TrimSpace(level)))
		if i >= 0 && seen&(1<<i) == 0 {
			c.efforts[i] += delta
			seen |= 1 << i
		}
	}
}

// Only modify a catalog copy. A shared fallback must satisfy every discrete
// declaration, independently of the selected template and persistent mode.
func (c codexCatalogCapabilities) apply(out *ModelInfo, count int) {
	out.SupportConfigurationUpdate = count > 0 && c.updates == count
	thinking := out.Thinking
	if thinking == nil {
		return
	}
	persistent := count > 0 && c.persistent == count
	ultra := count > 0 && c.ultra == count
	if ultra && count > 1 && c.discrete > 0 {
		for i, support := range c.efforts {
			if support != c.discrete {
				out.codexUltraExcluded |= 1 << i
			}
		}
		ultra = out.codexUltraExcluded != (1<<len(codexUltraEfforts))-1
	}
	thinking.Modes = slices.DeleteFunc(thinking.Modes, func(mode string) bool {
		return mode == "persistent" && !persistent || mode == "ultra" && !ultra
	})
	if !ultra {
		thinking.Levels = slices.DeleteFunc(thinking.Levels, func(level string) bool { return level == "ultra" })
	}
}

func (reg *ModelRegistration) catalogSuspended(client string) bool {
	reason, ok := reg.SuspendedClients[client]
	return ok && !modelSuspensionIsQuotaOnly(reason) && !modelSuspensionIsNotFound(reason)
}

// A shared Codex slug can only advertise capabilities common to eligible routes.
func (r *ModelRegistry) catalogModelLocked(reg *ModelRegistration, info *ModelInfo, providers []string, availability ClientModelAvailability, now time.Time) *ModelInfo {
	if info == nil {
		return nil
	}
	if len(providers) != 1 {
		// A legacy Ultra in Levels must not bypass the native provider check.
		out := cloneModelInfo(info)
		codexCatalogCapabilities{}.apply(out, 0)
		return out
	}
	if providers[0] != "codex" {
		if info == reg.Info && r.clientProviders[reg.infoClientID] == "codex" {
			info = reg.InfoByProvider[providers[0]]
		}
		return cloneModelInfo(info)
	}
	info = reg.InfoByProvider["codex"]
	owner := reg.infoClientByProvider["codex"]
	if reg.catalogSuspended(owner) || !availability.Available(owner, info.ID, now) {
		// Only skip excluded routes for this slug. The surviving declaration
		// supplies its own upstream template, effort order and defaults.
		for i := len(reg.codexClients) - 1; i >= 0; i-- {
			client := reg.codexClients[i]
			if !reg.catalogSuspended(client) && availability.Available(client, info.ID, now) {
				info = r.clientModelInfos[client][info.ID]
				break
			}
		}
	}
	out := cloneModelInfo(info)
	count, capabilities := reg.Providers["codex"], reg.codexCapabilities
	for client := range reg.SuspendedClients {
		if r.clientProviders[client] != "codex" || !reg.catalogSuspended(client) {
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
	catalog := ModelCatalogSnapshot{
		Metadata:  make(map[string]*ModelInfo, len(r.models)),
		Providers: make(map[string][]string, len(r.models)),
	}
	catalog.Models, _ = r.buildAvailableModelsLocked("openai", time.Now(), &catalog)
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
	availability, now := r.availabilityLocked(), time.Now()
	reg = r.availableRegistrationLocked(id, reg, availability, now)
	ps := r.providersForRegistrationLocked(reg, now)
	native := len(ps) == 1 && ps[0] == "codex"
	info := r.catalogModelLocked(reg, reg.Info, ps, availability, now)
	if !native && info != nil {
		info.SupportConfigurationUpdate = false
	}
	return info, native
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
	availability, now := r.availabilityLocked(), time.Now()
	for id, registration := range r.models {
		if registration == nil {
			continue
		}
		registration = r.availableRegistrationLocked(id, registration, availability, now)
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
			info = r.catalogModelLocked(registration, info, providers, availability, now)
			if model := r.convertModelToMap(info, handlerType); model != nil {
				catalog.Models = append(catalog.Models, model)
				catalog.Metadata[id] = info
				catalog.Providers[id] = providers
			}
		}
	}
	return catalog
}
