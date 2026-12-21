package auth

import (
	"sort"
	"strings"
)

// List returns all auth entries currently known by the manager.
func (m *Manager) List() []*Auth {
	return m.readCredentials().list()
}

func (view credentialReader) list() []*Auth {
	if view.directory == nil {
		return nil
	}
	view.guard.RLock()
	defer view.guard.RUnlock()
	list := make([]*Auth, 0, view.directory.count())
	for _, auth := range view.directory.all {
		list = append(list, auth.Clone())
	}
	return list
}

// Count returns the number of runtime credentials without cloning them.
func (m *Manager) Count() int {
	return m.readCredentials().count()
}

func (view credentialReader) count() int {
	if view.directory == nil {
		return 0
	}
	view.guard.RLock()
	count := view.directory.count()
	view.guard.RUnlock()
	return count
}

// ListMetadataSummaries returns lightweight runtime auth snapshots containing
// only the requested metadata keys. It is intended for management indexes that
// must inspect every credential without cloning tokens, cookies, or model maps.
func (m *Manager) ListMetadataSummaries(metadataKeys ...string) []*Auth {
	return m.readCredentials().listMetadataSummaries(metadataKeys...)
}

func (view credentialReader) listMetadataSummaries(metadataKeys ...string) []*Auth {
	if view.directory == nil {
		return nil
	}
	keySet := make(map[string]struct{}, len(metadataKeys))
	for _, key := range metadataKeys {
		if key = strings.TrimSpace(key); key != "" {
			keySet[key] = struct{}{}
		}
	}
	view.guard.RLock()
	ids := make([]string, 0, view.directory.count())
	for id := range view.directory.all {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	list := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		auth := view.directory.get(id)
		if auth == nil {
			continue
		}
		summary := &Auth{
			ID:               auth.ID,
			Index:            auth.Index,
			Provider:         auth.Provider,
			Prefix:           auth.Prefix,
			FileName:         auth.FileName,
			Label:            auth.Label,
			Status:           auth.Status,
			StatusMessage:    auth.StatusMessage,
			Disabled:         auth.Disabled,
			Unavailable:      auth.Unavailable,
			CreatedAt:        auth.CreatedAt,
			UpdatedAt:        auth.UpdatedAt,
			LastRefreshedAt:  auth.LastRefreshedAt,
			NextRefreshAfter: auth.NextRefreshAfter,
			NextRetryAfter:   auth.NextRetryAfter,
			CooldownScope:    auth.CooldownScope,
		}
		if len(auth.Attributes) > 0 {
			summary.Attributes = make(map[string]string, len(auth.Attributes))
			for key, value := range auth.Attributes {
				summary.Attributes[key] = value
			}
		}
		if len(keySet) > 0 && len(auth.Metadata) > 0 {
			summary.Metadata = make(map[string]any, len(keySet))
			for key := range keySet {
				if value, ok := auth.Metadata[key]; ok {
					summary.Metadata[key] = cloneMetadataValue(value)
				}
			}
		}
		if _, requested := keySet["plan_type"]; requested {
			if summary.Metadata == nil {
				summary.Metadata = make(map[string]any, 1)
			}
			if _, explicit := summary.Metadata["plan_type"]; !explicit {
				if planType := strings.TrimSpace(view.directory.planFor(id)); planType != "" {
					summary.Metadata["plan_type"] = planType
				}
			}
		}
		if auth.LastError != nil {
			summary.LastError = cloneError(auth.LastError)
		}
		list = append(list, summary)
	}
	view.guard.RUnlock()
	return list
}

// GetByID retrieves an auth entry by its ID.
func (m *Manager) GetByID(id string) (*Auth, bool) {
	return m.readCredentials().getByID(id)
}

func (view credentialReader) getByID(id string) (*Auth, bool) {
	if view.directory == nil || id == "" {
		return nil, false
	}
	view.guard.RLock()
	defer view.guard.RUnlock()
	auth, ok := view.directory.lookup(id)
	if !ok {
		return nil, false
	}
	return auth.Clone(), true
}

// Executor returns the registered provider executor for a provider key.
func (m *Manager) Executor(provider string) (ProviderExecutor, bool) {
	if m == nil {
		return nil, false
	}
	provider = strings.TrimSpace(provider)
	if provider == "" {
		return nil, false
	}

	m.mu.RLock()
	executor, okExecutor := m.executors[provider]
	if !okExecutor {
		lowerProvider := strings.ToLower(provider)
		if lowerProvider != provider {
			executor, okExecutor = m.executors[lowerProvider]
		}
	}
	m.mu.RUnlock()

	if !okExecutor || executor == nil {
		return nil, false
	}
	return executor, true
}

// CloseExecutionSession asks all registered executors to release the supplied execution session.
func (m *Manager) CloseExecutionSession(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if m == nil || sessionID == "" {
		return
	}

	m.mu.RLock()
	executors := make([]ProviderExecutor, 0, len(m.executors))
	for _, exec := range m.executors {
		executors = append(executors, exec)
	}
	m.mu.RUnlock()

	for i := range executors {
		if closer, ok := executors[i].(ExecutionSessionCloser); ok && closer != nil {
			closer.CloseExecutionSession(sessionID)
		}
	}
}
