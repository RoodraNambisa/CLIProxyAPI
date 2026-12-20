package registry

import "strings"

func GetCopilotModels() []*ModelInfo { return cloneModelInfos(getModels().copilotModels()) }

func LookupCopilotModel(id string) *ModelInfo {
	for _, m := range getModels().copilotModels() {
		if m != nil && m.ID == id {
			return cloneModelInfo(m)
		}
	}
	return nil
}

// ClientRoute returns the registered source without cloning the full catalog.
func (r *ModelRegistry) ClientRoute(client, model string) (source string, decisions bool) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	entries := r.clientModelInfos[client]
	info := entries[model]
	if info == nil {
		for id, entry := range entries {
			if strings.EqualFold(id, model) {
				info = entry
				break
			}
		}
	}
	if info == nil {
		return "", false
	}
	if info.UpstreamID != "" {
		return info.UpstreamID, info.SupportsDecisions
	}
	return info.ID, info.SupportsDecisions
}

// ClientDecisionsRoutes returns only explicitly advertised capability entries.
func (r *ModelRegistry) ClientDecisionsRoutes(client string) map[string]string {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	var out map[string]string
	for id, m := range r.clientModelInfos[client] {
		if m != nil && m.SupportsDecisions {
			if out == nil {
				out = make(map[string]string)
			}
			out[id] = m.UpstreamID
		}
	}
	return out
}
