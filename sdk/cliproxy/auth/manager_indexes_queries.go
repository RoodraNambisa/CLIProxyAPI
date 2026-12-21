package auth

import (
	"sort"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// ChatGPTWebDependencyIndexSnapshot returns the current dependency graph and
// whether it includes a successful complete persistence-store enumeration.
func (m *Manager) ChatGPTWebDependencyIndexSnapshot() (*ChatGPTWebDependencyGraph, bool) {
	if m == nil {
		return BuildChatGPTWebDependencyGraph(nil), false
	}
	m.mu.RLock()
	auths := make([]*Auth, 0, len(m.credentials.indexes.relations.records))
	for _, auth := range m.credentials.indexes.relations.records {
		if auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	complete := m.credentials.indexes.relations.complete
	m.mu.RUnlock()
	return BuildChatGPTWebDependencyGraph(auths), complete
}

// ChatGPTWebDependencyGraphForAuths builds the dependency view needed to
// render the supplied auths without cloning unrelated credentials. The cost is
// proportional to the targets and their linked sources or dependents.
func (m *Manager) ChatGPTWebDependencyGraphForAuths(auths []*Auth) (*ChatGPTWebDependencyGraph, bool) {
	if m == nil || len(auths) == 0 {
		return BuildChatGPTWebDependencyGraph(nil), false
	}
	targets := make(map[string]*Auth, len(auths))
	neededIDs := make(map[string]struct{}, len(auths))
	for _, auth := range auths {
		if auth == nil || strings.TrimSpace(auth.ID) == "" {
			continue
		}
		id := strings.TrimSpace(auth.ID)
		targets[id] = auth
		neededIDs[id] = struct{}{}
	}
	m.mu.RLock()
	for _, auth := range targets {
		if uid := ChatGPTWebCredentialUID(auth); uid != "" && strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
			for id := range m.credentials.indexes.relations.sources[uid] {
				neededIDs[id] = struct{}{}
			}
			for id := range m.credentials.indexes.relations.dependents[uid] {
				neededIDs[id] = struct{}{}
			}
		}
		if uid := ChatGPTWebLinkedSourceUID(auth); uid != "" {
			for id := range m.credentials.indexes.relations.sources[uid] {
				neededIDs[id] = struct{}{}
			}
		}
	}
	ids := make([]string, 0, len(neededIDs))
	for id := range neededIDs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	graphAuths := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		if target := targets[id]; target != nil {
			graphAuths = append(graphAuths, target.Clone())
			continue
		}
		if indexed := m.credentials.indexes.relations.records[id]; indexed != nil {
			graphAuths = append(graphAuths, indexed.Clone())
		}
	}
	complete := m.credentials.indexes.relations.complete
	m.mu.RUnlock()
	return BuildChatGPTWebDependencyGraph(graphAuths), complete
}

// ChatGPTWebSourceByCredentialUID resolves one Codex source directly from the
// incremental dependency index. Duplicate UIDs are reported as ambiguous.
func (m *Manager) ChatGPTWebSourceByCredentialUID(uid string) (*Auth, bool, bool) {
	if m == nil || strings.TrimSpace(uid) == "" {
		return nil, false, false
	}
	uid = strings.TrimSpace(uid)
	m.mu.RLock()
	ids := m.credentials.indexes.relations.sources[uid]
	complete := m.credentials.indexes.relations.complete
	if len(ids) != 1 {
		ambiguous := len(ids) > 1
		m.mu.RUnlock()
		return nil, ambiguous, complete
	}
	var source *Auth
	for id := range ids {
		if indexed := m.credentials.indexes.relations.records[id]; indexed != nil {
			source = indexed.Clone()
		}
	}
	m.mu.RUnlock()
	return source, false, complete
}

// ChatGPTWebDependentsForSource resolves linked Web credentials in time
// proportional to the number of dependents for this source UID.
func (m *Manager) ChatGPTWebDependentsForSource(source *Auth) ([]*Auth, bool, bool) {
	uid := ChatGPTWebCredentialUID(source)
	if m == nil || uid == "" {
		return nil, false, false
	}
	m.mu.RLock()
	complete := m.credentials.indexes.relations.complete
	if len(m.credentials.indexes.relations.sources[uid]) > 1 {
		m.mu.RUnlock()
		return nil, true, complete
	}
	ids := m.credentials.indexes.relations.dependents[uid]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	dependents := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		indexed := m.credentials.indexes.relations.records[id]
		if indexed != nil && ChatGPTWebLinkedSourceMatches(indexed, source) {
			dependents = append(dependents, indexed.Clone())
		}
	}
	m.mu.RUnlock()
	return dependents, false, complete
}

// ChatGPTWebDependentsBySourceUID resolves linked Web credentials directly
// from the incremental dependency index when the caller already has the stable
// Codex credential UID.
func (m *Manager) ChatGPTWebDependentsBySourceUID(uid string) ([]*Auth, bool) {
	if m == nil || strings.TrimSpace(uid) == "" {
		return nil, false
	}
	uid = strings.TrimSpace(uid)
	m.mu.RLock()
	ids := m.credentials.indexes.relations.dependents[uid]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	dependents := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		indexed := m.credentials.indexes.relations.records[id]
		if indexed != nil && ChatGPTWebLinkedSourceUID(indexed) == uid {
			dependents = append(dependents, indexed.Clone())
		}
	}
	complete := m.credentials.indexes.relations.complete
	m.mu.RUnlock()
	return dependents, complete
}

// markChatGPTWebDependencyIndexDirtyLocked invalidates the authoritative store
// view after a persistence outcome becomes uncertain. The caller must hold
// m.mu for writing.
func (d *credentialDirectory) markChatGPTWebDependencyIndexDirtyLocked() {
	d.invalidateSnapshotLocked()
	d.revision++
	d.persistedRevision++
}

// MarkChatGPTWebDependencyIndexDirty forces dependency-sensitive operations to
// refresh from persistence before making destructive decisions.
func (m *Manager) MarkChatGPTWebDependencyIndexDirty() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.credentials.markChatGPTWebDependencyIndexDirtyLocked()
	m.mu.Unlock()
}

// ChatGPTWebAuthsByEmail returns runtime ChatGPT Web auths for one normalized
// email. The completeness flag is false when a persisted-only candidate exists
// or the persistence index is stale.
func (m *Manager) ChatGPTWebAuthsByEmail(email string) ([]*Auth, bool) {
	if m == nil {
		return nil, false
	}
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" {
		m.mu.RLock()
		complete := m.credentials.indexes.relations.identitiesComplete
		m.mu.RUnlock()
		return nil, complete
	}
	m.mu.RLock()
	ids := m.credentials.indexes.relations.identityOwners["email:"+email]
	ordered := make([]string, 0, len(ids))
	complete := m.credentials.indexes.relations.identitiesComplete
	for id := range ids {
		ordered = append(ordered, id)
		if m.credentials.get(id) == nil {
			complete = false
		}
	}
	sort.Strings(ordered)
	auths := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		if auth := m.credentials.get(id); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	return auths, complete
}

// PersistedAuthByID resolves an auth from the latest complete persistence
// index without cloning unrelated records. The completeness flag is false
// after an external mutation has invalidated the index.
func (m *Manager) PersistedAuthByID(id string) (*Auth, bool) {
	if m == nil || strings.TrimSpace(id) == "" {
		return nil, false
	}
	id = strings.TrimSpace(id)
	m.mu.RLock()
	auth := m.credentials.indexes.relations.persisted[id]
	complete := m.credentials.indexes.relations.identitiesComplete
	if auth != nil {
		auth = auth.Clone()
	}
	m.mu.RUnlock()
	return auth, complete
}

func (m *Manager) persistedAuthIndexSnapshot() ([]*Auth, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.RLock()
	complete := m.credentials.indexes.relations.identitiesComplete && m.credentials.indexes.relations.complete
	ids := make([]string, 0, len(m.credentials.indexes.relations.persisted))
	for id := range m.credentials.indexes.relations.persisted {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	auths := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		if auth := m.credentials.indexes.relations.persisted[id]; auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	return auths, complete
}

// ChatGPTWebIdentityConflicts returns runtime candidates that represent the
// same account as incoming. It avoids cloning unrelated credentials.
func (m *Manager) ChatGPTWebIdentityConflicts(incoming *Auth, excludedID string) ([]*Auth, bool) {
	if m == nil || incoming == nil {
		return nil, false
	}
	keys := chatGPTWebIdentityIndexKeys(incoming)
	m.mu.RLock()
	candidateIDs := make(map[string]struct{})
	complete := m.credentials.indexes.relations.identitiesComplete
	for _, key := range keys {
		for id := range m.credentials.indexes.relations.identityOwners[key] {
			if id == excludedID {
				continue
			}
			candidateIDs[id] = struct{}{}
			if m.credentials.get(id) == nil {
				complete = false
			}
		}
	}
	ordered := make([]string, 0, len(candidateIDs))
	for id := range candidateIDs {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	conflicts := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		if candidate := m.credentials.get(id); candidate != nil && ChatGPTWebCredentialIdentityConflict(candidate, incoming) {
			conflicts = append(conflicts, candidate.Clone())
		}
	}
	m.mu.RUnlock()
	return conflicts, complete
}

// ChatGPTWebAuthIDsByEmail returns only matching runtime IDs for refresh-lock
// coordination. The operation is proportional to the matching accounts.
func (m *Manager) ChatGPTWebAuthIDsByEmail(email string) []string {
	auths, _ := m.ChatGPTWebAuthsByEmail(email)
	ids := make([]string, 0, len(auths))
	for _, auth := range auths {
		if auth != nil {
			ids = append(ids, auth.ID)
		}
	}
	return ids
}

// ChatGPTWebAuths returns only runtime ChatGPT Web credentials in stable ID
// order. It avoids cloning unrelated providers for provider-owned maintenance.
func (m *Manager) ChatGPTWebAuths() []*Auth {
	return m.AuthsForProviders(chatgptwebauth.Provider)
}

// AuthsForProviders returns runtime credentials for the requested providers in
// stable ID order without cloning unrelated credentials.
func (m *Manager) AuthsForProviders(providers ...string) []*Auth {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	uniqueIDs := make(map[string]struct{})
	for _, provider := range providers {
		providerKey := strings.ToLower(strings.TrimSpace(provider))
		for id := range m.credentials.indexes.providers.ids[providerKey] {
			uniqueIDs[id] = struct{}{}
		}
	}
	ids := make([]string, 0, len(uniqueIDs))
	for id := range uniqueIDs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	auths := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		if auth := m.credentials.get(id); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	return auths
}

// AuthIDsForProviders returns stable runtime IDs without cloning credentials.
func (m *Manager) AuthIDsForProviders(providers ...string) []string {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	uniqueIDs := make(map[string]struct{})
	for _, provider := range providers {
		providerKey := strings.ToLower(strings.TrimSpace(provider))
		for id := range m.credentials.indexes.providers.ids[providerKey] {
			uniqueIDs[id] = struct{}{}
		}
	}
	ids := make([]string, 0, len(uniqueIDs))
	for id := range uniqueIDs {
		ids = append(ids, id)
	}
	m.mu.RUnlock()
	sort.Strings(ids)
	return ids
}

// AuthIDs returns all runtime IDs in stable order without cloning credentials.
func (m *Manager) AuthIDs() []string {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	ids := make([]string, 0, m.credentials.count())
	for id := range m.credentials.all {
		ids = append(ids, id)
	}
	m.mu.RUnlock()
	sort.Strings(ids)
	return ids
}

// ManagementAuthCatalogRevision returns the revision of list-visible auth fields.
func (m *Manager) ManagementAuthCatalogRevision() uint64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	revision := m.credentials.indexes.revision
	m.mu.RUnlock()
	return revision
}

// ManagementAuthCatalogSnapshot returns non-sensitive auth summaries for list filtering.
func (m *Manager) ManagementAuthCatalogSnapshot() (uint64, []*Auth) {
	if m == nil {
		return 0, nil
	}
	m.mu.RLock()
	revision := m.credentials.indexes.revision
	ids := make([]string, 0, len(m.credentials.indexes.management))
	for id := range m.credentials.indexes.management {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	auths := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		if auth := m.credentials.indexes.management[id]; auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	return revision, auths
}

// GetByIDs clones only the requested runtime credentials in request order.
func (m *Manager) GetByIDs(ids []string) []*Auth {
	if m == nil || len(ids) == 0 {
		return nil
	}
	m.mu.RLock()
	auths := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		if auth := m.credentials.get(strings.TrimSpace(id)); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	return auths
}

// GetByAuthIndex returns the first stable runtime credential for an auth index.
func (m *Manager) GetByAuthIndex(index string) (*Auth, bool) {
	if m == nil || strings.TrimSpace(index) == "" {
		return nil, false
	}
	index = strings.TrimSpace(index)
	m.mu.RLock()
	ids := m.credentials.indexes.byIndex[index]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	var auth *Auth
	for _, id := range ordered {
		if current := m.credentials.get(id); current != nil {
			auth = current.Clone()
			break
		}
	}
	m.mu.RUnlock()
	return auth, auth != nil
}

// GetByAuthIndexes resolves the first stable runtime credential for each index.
func (m *Manager) GetByAuthIndexes(indexes []string) map[string]*Auth {
	result := make(map[string]*Auth, len(indexes))
	if m == nil || len(indexes) == 0 {
		return result
	}
	m.mu.RLock()
	for _, rawIndex := range indexes {
		index := strings.TrimSpace(rawIndex)
		if index == "" || result[index] != nil {
			continue
		}
		ids := m.credentials.indexes.byIndex[index]
		ordered := make([]string, 0, len(ids))
		for id := range ids {
			ordered = append(ordered, id)
		}
		sort.Strings(ordered)
		for _, id := range ordered {
			if auth := m.credentials.get(id); auth != nil {
				result[index] = auth.Clone()
				break
			}
		}
	}
	m.mu.RUnlock()
	return result
}

// AuthsForManagedFileName returns indexed filename candidates in stable ID order.
func (m *Manager) AuthsForManagedFileName(name string) []*Auth {
	if m == nil {
		return nil
	}
	key := managedFileLookupKey(name)
	if key == "" {
		return nil
	}
	m.mu.RLock()
	ids := m.credentials.indexes.files.byName[key]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	auths := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		if auth := m.credentials.get(id); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	return auths
}

// AuthIndexSnapshot returns the immutable public auth indexes without cloning
// credential metadata.
func (m *Manager) AuthIndexSnapshot() map[string]string {
	if m == nil {
		return map[string]string{}
	}
	m.mu.RLock()
	indexes := make(map[string]string, len(m.credentials.indexes.byID))
	for id, index := range m.credentials.indexes.byID {
		indexes[id] = index
	}
	m.mu.RUnlock()
	return indexes
}
