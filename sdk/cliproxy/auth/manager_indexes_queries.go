package auth

import (
	"sort"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// ChatGPTWebDependencyIndexSnapshot returns the current dependency graph and
// whether it includes a successful complete persistence-store enumeration.
func (m *Manager) ChatGPTWebDependencyIndexSnapshot() (*ChatGPTWebDependencyGraph, bool) {
	return m.readCredentials().chatGPTWebDependencyIndexSnapshot()
}

func (view credentialReader) chatGPTWebDependencyIndexSnapshot() (*ChatGPTWebDependencyGraph, bool) {
	if view.directory == nil {
		return BuildChatGPTWebDependencyGraph(nil), false
	}
	view.guard.RLock()
	auths := make([]*Auth, 0, len(view.directory.indexes.relations.records))
	for _, auth := range view.directory.indexes.relations.records {
		if auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	complete := view.directory.indexes.relations.complete
	view.guard.RUnlock()
	return BuildChatGPTWebDependencyGraph(auths), complete
}

// ChatGPTWebDependencyGraphForAuths builds the dependency view needed to
// render the supplied auths without cloning unrelated credentials. The cost is
// proportional to the targets and their linked sources or dependents.
func (m *Manager) ChatGPTWebDependencyGraphForAuths(auths []*Auth) (*ChatGPTWebDependencyGraph, bool) {
	return m.readCredentials().chatGPTWebDependencyGraphForAuths(auths)
}

func (view credentialReader) chatGPTWebDependencyGraphForAuths(auths []*Auth) (*ChatGPTWebDependencyGraph, bool) {
	if view.directory == nil || len(auths) == 0 {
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
	view.guard.RLock()
	for _, auth := range targets {
		if uid := ChatGPTWebCredentialUID(auth); uid != "" && strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
			for id := range view.directory.indexes.relations.sources[uid] {
				neededIDs[id] = struct{}{}
			}
			for id := range view.directory.indexes.relations.dependents[uid] {
				neededIDs[id] = struct{}{}
			}
		}
		if uid := ChatGPTWebLinkedSourceUID(auth); uid != "" {
			for id := range view.directory.indexes.relations.sources[uid] {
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
		if indexed := view.directory.indexes.relations.records[id]; indexed != nil {
			graphAuths = append(graphAuths, indexed.Clone())
		}
	}
	complete := view.directory.indexes.relations.complete
	view.guard.RUnlock()
	return BuildChatGPTWebDependencyGraph(graphAuths), complete
}

// ChatGPTWebSourceByCredentialUID resolves one Codex source directly from the
// incremental dependency index. Duplicate UIDs are reported as ambiguous.
func (m *Manager) ChatGPTWebSourceByCredentialUID(uid string) (*Auth, bool, bool) {
	return m.readCredentials().chatGPTWebSourceByCredentialUID(uid)
}

func (view credentialReader) chatGPTWebSourceByCredentialUID(uid string) (*Auth, bool, bool) {
	if view.directory == nil || strings.TrimSpace(uid) == "" {
		return nil, false, false
	}
	uid = strings.TrimSpace(uid)
	view.guard.RLock()
	ids := view.directory.indexes.relations.sources[uid]
	complete := view.directory.indexes.relations.complete
	if len(ids) != 1 {
		ambiguous := len(ids) > 1
		view.guard.RUnlock()
		return nil, ambiguous, complete
	}
	var source *Auth
	for id := range ids {
		if indexed := view.directory.indexes.relations.records[id]; indexed != nil {
			source = indexed.Clone()
		}
	}
	view.guard.RUnlock()
	return source, false, complete
}

// ChatGPTWebDependentsForSource resolves linked Web credentials in time
// proportional to the number of dependents for this source UID.
func (m *Manager) ChatGPTWebDependentsForSource(source *Auth) ([]*Auth, bool, bool) {
	return m.readCredentials().chatGPTWebDependentsForSource(source)
}

func (view credentialReader) chatGPTWebDependentsForSource(source *Auth) ([]*Auth, bool, bool) {
	uid := ChatGPTWebCredentialUID(source)
	if view.directory == nil || uid == "" {
		return nil, false, false
	}
	view.guard.RLock()
	complete := view.directory.indexes.relations.complete
	if len(view.directory.indexes.relations.sources[uid]) > 1 {
		view.guard.RUnlock()
		return nil, true, complete
	}
	ids := view.directory.indexes.relations.dependents[uid]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	dependents := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		indexed := view.directory.indexes.relations.records[id]
		if indexed != nil && ChatGPTWebLinkedSourceMatches(indexed, source) {
			dependents = append(dependents, indexed.Clone())
		}
	}
	view.guard.RUnlock()
	return dependents, false, complete
}

// ChatGPTWebDependentsBySourceUID resolves linked Web credentials directly
// from the incremental dependency index when the caller already has the stable
// Codex credential UID.
func (m *Manager) ChatGPTWebDependentsBySourceUID(uid string) ([]*Auth, bool) {
	return m.readCredentials().chatGPTWebDependentsBySourceUID(uid)
}

func (view credentialReader) chatGPTWebDependentsBySourceUID(uid string) ([]*Auth, bool) {
	if view.directory == nil || strings.TrimSpace(uid) == "" {
		return nil, false
	}
	uid = strings.TrimSpace(uid)
	view.guard.RLock()
	ids := view.directory.indexes.relations.dependents[uid]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	dependents := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		indexed := view.directory.indexes.relations.records[id]
		if indexed != nil && ChatGPTWebLinkedSourceUID(indexed) == uid {
			dependents = append(dependents, indexed.Clone())
		}
	}
	complete := view.directory.indexes.relations.complete
	view.guard.RUnlock()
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
	m.editCredentials().invalidateDependencies()
}

// ChatGPTWebAuthsByEmail returns runtime ChatGPT Web auths for one normalized
// email. The completeness flag is false when a persisted-only candidate exists
// or the persistence index is stale.
func (m *Manager) ChatGPTWebAuthsByEmail(email string) ([]*Auth, bool) {
	return m.readCredentials().chatGPTWebAuthsByEmail(email)
}

func (view credentialReader) chatGPTWebAuthsByEmail(email string) ([]*Auth, bool) {
	if view.directory == nil {
		return nil, false
	}
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" {
		view.guard.RLock()
		complete := view.directory.indexes.relations.identitiesComplete
		view.guard.RUnlock()
		return nil, complete
	}
	view.guard.RLock()
	ids := view.directory.indexes.relations.identityOwners["email:"+email]
	ordered := make([]string, 0, len(ids))
	complete := view.directory.indexes.relations.identitiesComplete
	for id := range ids {
		ordered = append(ordered, id)
		if view.directory.get(id) == nil {
			complete = false
		}
	}
	sort.Strings(ordered)
	auths := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		if auth := view.directory.get(id); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	view.guard.RUnlock()
	return auths, complete
}

// PersistedAuthByID resolves an auth from the latest complete persistence
// index without cloning unrelated records. The completeness flag is false
// after an external mutation has invalidated the index.
func (m *Manager) PersistedAuthByID(id string) (*Auth, bool) {
	return m.readCredentials().persistedAuthByID(id)
}

func (view credentialReader) persistedAuthByID(id string) (*Auth, bool) {
	auth, complete := view.storedGeneration(id)
	if auth != nil {
		auth = auth.Clone()
	}
	return auth, complete
}

// Persisted records are replaced whole. Internal callers can retain the
// immutable generation but must clone it before exposing or modifying it.
func (view credentialReader) storedGeneration(id string) (*Auth, bool) {
	if view.directory == nil || strings.TrimSpace(id) == "" {
		return nil, false
	}
	id = strings.TrimSpace(id)
	view.guard.RLock()
	auth := view.directory.indexes.relations.persisted[id]
	complete := view.directory.indexes.relations.identitiesComplete
	view.guard.RUnlock()
	return auth, complete
}

func (view credentialReader) persistedAuthIndexSnapshot() ([]*Auth, bool) {
	if view.directory == nil {
		return nil, false
	}
	view.guard.RLock()
	complete := view.directory.indexes.relations.identitiesComplete && view.directory.indexes.relations.complete
	ids := make([]string, 0, len(view.directory.indexes.relations.persisted))
	for id := range view.directory.indexes.relations.persisted {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	auths := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		if auth := view.directory.indexes.relations.persisted[id]; auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	view.guard.RUnlock()
	return auths, complete
}

// ChatGPTWebIdentityConflicts returns runtime candidates that represent the
// same account as incoming. It avoids cloning unrelated credentials.
func (m *Manager) ChatGPTWebIdentityConflicts(incoming *Auth, excludedID string) ([]*Auth, bool) {
	return m.readCredentials().chatGPTWebIdentityConflicts(incoming, excludedID)
}

func (view credentialReader) chatGPTWebIdentityConflicts(incoming *Auth, excludedID string) ([]*Auth, bool) {
	if view.directory == nil || incoming == nil {
		return nil, false
	}
	keys := chatGPTWebIdentityIndexKeys(incoming)
	view.guard.RLock()
	candidateIDs := make(map[string]struct{})
	complete := view.directory.indexes.relations.identitiesComplete
	for _, key := range keys {
		for id := range view.directory.indexes.relations.identityOwners[key] {
			if id == excludedID {
				continue
			}
			candidateIDs[id] = struct{}{}
			if view.directory.get(id) == nil {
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
		if candidate := view.directory.get(id); candidate != nil && ChatGPTWebCredentialIdentityConflict(candidate, incoming) {
			conflicts = append(conflicts, candidate.Clone())
		}
	}
	view.guard.RUnlock()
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
	return m.readCredentials().authsForProviders(providers...)
}

func (view credentialReader) authsForProviders(providers ...string) []*Auth {
	if view.directory == nil {
		return nil
	}
	view.guard.RLock()
	uniqueIDs := make(map[string]struct{})
	for _, provider := range providers {
		providerKey := strings.ToLower(strings.TrimSpace(provider))
		for id := range view.directory.indexes.providers.ids[providerKey] {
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
		if auth := view.directory.get(id); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	view.guard.RUnlock()
	return auths
}

// AuthIDsForProviders returns stable runtime IDs without cloning credentials.
func (m *Manager) AuthIDsForProviders(providers ...string) []string {
	return m.readCredentials().authIDsForProviders(providers...)
}

func (view credentialReader) authIDsForProviders(providers ...string) []string {
	if view.directory == nil {
		return nil
	}
	view.guard.RLock()
	uniqueIDs := make(map[string]struct{})
	for _, provider := range providers {
		providerKey := strings.ToLower(strings.TrimSpace(provider))
		for id := range view.directory.indexes.providers.ids[providerKey] {
			uniqueIDs[id] = struct{}{}
		}
	}
	ids := make([]string, 0, len(uniqueIDs))
	for id := range uniqueIDs {
		ids = append(ids, id)
	}
	view.guard.RUnlock()
	sort.Strings(ids)
	return ids
}

// AuthIDs returns all runtime IDs in stable order without cloning credentials.
func (m *Manager) AuthIDs() []string {
	return m.readCredentials().authIDs()
}

func (view credentialReader) authIDs() []string {
	if view.directory == nil {
		return nil
	}
	view.guard.RLock()
	ids := make([]string, 0, view.directory.count())
	for id := range view.directory.all {
		ids = append(ids, id)
	}
	view.guard.RUnlock()
	sort.Strings(ids)
	return ids
}

// ManagementAuthCatalogRevision returns the revision of list-visible auth fields.
func (m *Manager) ManagementAuthCatalogRevision() uint64 {
	return m.readCredentials().managementAuthCatalogRevision()
}

func (view credentialReader) managementAuthCatalogRevision() uint64 {
	if view.directory == nil {
		return 0
	}
	view.guard.RLock()
	revision := view.directory.indexes.revision
	view.guard.RUnlock()
	return revision
}

// ManagementAuthCatalogSnapshot returns non-sensitive auth summaries for list filtering.
func (m *Manager) ManagementAuthCatalogSnapshot() (uint64, []*Auth) {
	return m.readCredentials().managementAuthCatalogSnapshot()
}

func (view credentialReader) managementAuthCatalogSnapshot() (uint64, []*Auth) {
	if view.directory == nil {
		return 0, nil
	}
	view.guard.RLock()
	revision := view.directory.indexes.revision
	// The directory replaces whole summaries. Capture the generation and
	// references together, then release writers before sorting or cloning.
	auths := make([]*Auth, 0, len(view.directory.indexes.management))
	for _, auth := range view.directory.indexes.management {
		if auth != nil {
			auths = append(auths, auth)
		}
	}
	view.guard.RUnlock()
	sort.Slice(auths, func(i, j int) bool { return auths[i].ID < auths[j].ID })
	for i, auth := range auths {
		auths[i] = auth.Clone()
	}
	return revision, auths
}

// GetByIDs clones only the requested runtime credentials in request order.
func (m *Manager) GetByIDs(ids []string) []*Auth {
	return m.readCredentials().getByIDs(ids)
}

func (view credentialReader) getByIDs(ids []string) []*Auth {
	if view.directory == nil || len(ids) == 0 {
		return nil
	}
	view.guard.RLock()
	auths := make([]*Auth, 0, len(ids))
	for _, id := range ids {
		if auth := view.directory.get(strings.TrimSpace(id)); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	view.guard.RUnlock()
	return auths
}

// GetByAuthIndex returns the first stable runtime credential for an auth index.
func (m *Manager) GetByAuthIndex(index string) (*Auth, bool) {
	return m.readCredentials().getByAuthIndex(index)
}

func (view credentialReader) getByAuthIndex(index string) (*Auth, bool) {
	if view.directory == nil || strings.TrimSpace(index) == "" {
		return nil, false
	}
	index = strings.TrimSpace(index)
	view.guard.RLock()
	ids := view.directory.indexes.byIndex[index]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	var auth *Auth
	for _, id := range ordered {
		if current := view.directory.get(id); current != nil {
			auth = current.Clone()
			break
		}
	}
	view.guard.RUnlock()
	return auth, auth != nil
}

// GetByAuthIndexes resolves the first stable runtime credential for each index.
func (m *Manager) GetByAuthIndexes(indexes []string) map[string]*Auth {
	return m.readCredentials().getByAuthIndexes(indexes)
}

func (view credentialReader) getByAuthIndexes(indexes []string) map[string]*Auth {
	result := make(map[string]*Auth, len(indexes))
	if view.directory == nil || len(indexes) == 0 {
		return result
	}
	view.guard.RLock()
	for _, rawIndex := range indexes {
		index := strings.TrimSpace(rawIndex)
		if index == "" || result[index] != nil {
			continue
		}
		ids := view.directory.indexes.byIndex[index]
		ordered := make([]string, 0, len(ids))
		for id := range ids {
			ordered = append(ordered, id)
		}
		sort.Strings(ordered)
		for _, id := range ordered {
			if auth := view.directory.get(id); auth != nil {
				result[index] = auth.Clone()
				break
			}
		}
	}
	view.guard.RUnlock()
	return result
}

// AuthsForManagedFileName returns indexed filename candidates in stable ID order.
func (m *Manager) AuthsForManagedFileName(name string) []*Auth {
	return m.readCredentials().authsForManagedFileName(name)
}

func (view credentialReader) authsForManagedFileName(name string) []*Auth {
	if view.directory == nil {
		return nil
	}
	key := managedFileLookupKey(name)
	if key == "" {
		return nil
	}
	view.guard.RLock()
	ids := view.directory.indexes.files.byName[key]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	auths := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		if auth := view.directory.get(id); auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	view.guard.RUnlock()
	return auths
}

// AuthIndexSnapshot returns the immutable public auth indexes without cloning
// credential metadata.
func (m *Manager) AuthIndexSnapshot() map[string]string {
	return m.readCredentials().authIndexSnapshot()
}

func (view credentialReader) authIndexSnapshot() map[string]string {
	if view.directory == nil {
		return map[string]string{}
	}
	view.guard.RLock()
	indexes := make(map[string]string, len(view.directory.indexes.byID))
	for id, index := range view.directory.indexes.byID {
		indexes[id] = index
	}
	view.guard.RUnlock()
	return indexes
}
