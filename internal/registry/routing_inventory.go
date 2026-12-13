package registry

import "slices"

// RoutingModelIDs lists registered public IDs, including temporarily unavailable
// routes. Suggestions do not require building or exposing a full model catalog.
func (r *ModelRegistry) RoutingModelIDs(provider string, limit int) []string {
	r.mutex.RLock()
	ids := make([]string, 0, min(len(r.models), max(0, limit)))
	for name, model := range r.models {
		if model == nil || model.Count < 1 || name == "" || len(name) > 512 {
			continue
		}
		if provider == "" || model.Providers[provider] > 0 {
			ids = append(ids, name)
		}
	}
	r.mutex.RUnlock()
	slices.Sort(ids)
	if limit > 0 && len(ids) > limit {
		return slices.Clone(ids[:limit])
	}
	return ids
}

// FilteredRoute is a compact record used to evaluate priority changes without
// fetching a catalog, publishing temporary models or exposing provider metadata.
type FilteredRoute struct{ ID, UpstreamID string }

// RegisterFilteredClient publishes visible and filtered names atomically. Only
// the visible set is added to the public model registry and its reverse indexes.
func (r *ModelRegistry) RegisterFilteredClient(id, provider string, visible []*ModelInfo, filtered []*ModelInfo, preserve bool) {
	names := make([]FilteredRoute, 0, len(filtered))
	for _, model := range filtered {
		if model != nil && model.ID != "" {
			names = append(names, FilteredRoute{model.ID, model.UpstreamID})
		}
	}
	r.registerClient(id, provider, visible, !preserve, names)
}

// RoutingModelSource returns a client-specific upstream name and whether the
// model was removed by a credential rule in the last published registration.
func (r *ModelRegistry) RoutingModelSource(id, model string) (upstream string, filtered bool) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	if entry := r.clientModelInfos[id][model]; entry != nil {
		return entry.UpstreamID, false
	}
	for _, entry := range r.filteredRoutes[id] {
		if entry.ID == model {
			return entry.UpstreamID, true
		}
	}
	return "", false
}
