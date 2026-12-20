package auth

import (
	"sort"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	internalcodex "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func authRelevantToChatGPTWebDependencyIndex(auth *Auth) bool {
	if auth == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return ChatGPTWebCredentialUID(auth) != ""
	}
	return ChatGPTWebLinkedSourceUID(auth) != ""
}

func chatGPTWebIdentityIndexKeys(auth *Auth) []string {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return nil
	}
	reference := NewChatGPTWebCredentialReference(auth)
	keys := make([]string, 0, 5)
	for prefix, value := range map[string]string{
		"account:":  reference.accountHash,
		"user:":     reference.userHash,
		"subject:":  reference.subjectHash,
		"identity:": reference.identityHash,
	} {
		if value != "" {
			keys = append(keys, prefix+value)
		}
	}
	if email := chatGPTWebRegistrationEmail(auth); email != "" {
		keys = append(keys, "email:"+email)
	}
	sort.Strings(keys)
	return keys
}

func (idx *credentialRelations) removeIdentity(id string) {
	for _, key := range idx.identityKeys[id] {
		removeIDFromDependencySet(idx.identityOwners, key, id)
	}
	delete(idx.identityKeys, id)
}

func (idx *credentialRelations) addIdentity(auth *Auth) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	id := strings.TrimSpace(auth.ID)
	idx.removeIdentity(id)
	keys := chatGPTWebIdentityIndexKeys(auth)
	if len(keys) == 0 {
		return
	}
	idx.identityKeys[id] = keys
	for _, key := range keys {
		addIDToDependencySet(idx.identityOwners, key, id)
	}
}

func (idx *credentialRelations) store(auth *Auth) {
	if idx == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	idx.persisted[strings.TrimSpace(auth.ID)] = auth.Clone()
}

// recordPersistedAuthSave updates the indexed store view after a successful
// save. Runtime records remain authoritative for dependency and identity
// lookups, while persisted-only records must update those indexes immediately.
func (m *Manager) recordPersistedAuthSave(auth *Auth) {
	if m == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	id := strings.TrimSpace(auth.ID)
	m.mu.Lock()
	m.indexes.relations.store(auth)
	m.persistedAuthRevision++
	if m.auths[id] == nil {
		m.indexes.relations.replace(auth)
	}
	m.authIndexRevision++
	m.mu.Unlock()
}

func (idx *credentialRelations) removeStored(id string) {
	if idx == nil {
		return
	}
	id = strings.TrimSpace(id)
	delete(idx.persisted, id)
}

// recordPersistedAuthDeleteLocked removes one record from the authoritative
// store view and drops persisted-only dependency indexes when no runtime record
// remains. The caller must hold m.mu for writing.
func (m *Manager) recordPersistedAuthDeleteLocked(id string) {
	if m == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	m.persistedAuthRevision++
	if m.auths[id] == nil {
		m.removePersistedDependencyAuthLocked(id)
		return
	}
	m.indexes.relations.removeStored(id)
}

func addIDToDependencySet(index map[string]map[string]struct{}, key, id string) {
	key = strings.TrimSpace(key)
	id = strings.TrimSpace(id)
	if key == "" || id == "" {
		return
	}
	ids := index[key]
	if ids == nil {
		ids = make(map[string]struct{})
		index[key] = ids
	}
	ids[id] = struct{}{}
}

func removeIDFromDependencySet(index map[string]map[string]struct{}, key, id string) {
	ids := index[strings.TrimSpace(key)]
	if ids == nil {
		return
	}
	delete(ids, strings.TrimSpace(id))
	if len(ids) == 0 {
		delete(index, strings.TrimSpace(key))
	}
}

func (idx *credentialRelations) removeDependency(id string) {
	indexed := idx.records[id]
	if indexed == nil {
		return
	}
	if strings.EqualFold(strings.TrimSpace(indexed.Provider), "codex") {
		removeIDFromDependencySet(idx.sources, ChatGPTWebCredentialUID(indexed), id)
	}
	removeIDFromDependencySet(idx.dependents, ChatGPTWebLinkedSourceUID(indexed), id)
	delete(idx.records, id)
}

func (idx *credentialRelations) addDependency(auth *Auth) {
	if !authRelevantToChatGPTWebDependencyIndex(auth) {
		return
	}
	id := strings.TrimSpace(auth.ID)
	idx.removeDependency(id)
	idx.records[id] = auth.Clone()
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		addIDToDependencySet(idx.sources, ChatGPTWebCredentialUID(auth), id)
	}
	addIDToDependencySet(idx.dependents, ChatGPTWebLinkedSourceUID(auth), id)
}

func (idx *credentialIndexes) remove(id string) {
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	idx.providers.remove(id)
	idx.images.drop(id)
	idx.files.remove(id)
	if index := idx.byID[id]; index != "" {
		removeIDFromDependencySet(idx.byIndex, index, id)
	}
	delete(idx.byID, id)
	delete(idx.plans, id)
	idx.relations.removeDependency(id)
	idx.relations.removeIdentity(id)
}

func (idx *credentialIndexes) add(auth *Auth, cfg *internalconfig.Config, canonical, cleaning bool) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	id := strings.TrimSpace(auth.ID)
	if !canonical {
		// A non-canonical runtime key cannot be retrieved by the trimmed ID.
		idx.targets.incomplete = true
	}
	if index := strings.TrimSpace(auth.Index); index != "" {
		idx.byID[id] = index
		addIDToDependencySet(idx.byIndex, index, id)
	}
	idx.files.add(id, auth, cfg)
	if planType := strings.TrimSpace(internalcodex.EffectivePlanType(auth.Metadata)); planType != "" {
		idx.plans[id] = planType
	}
	idx.providers.add(auth)
	idx.relations.replace(auth)
	idx.updateViews(auth, cleaning)
}

// installAuthLocked atomically installs an auth and updates all Manager indexes.
// The caller must hold m.mu for writing.
func (m *Manager) installAuthLocked(id string, auth *Auth) {
	if m == nil || auth == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" {
		id = strings.TrimSpace(auth.ID)
	}
	if id == "" {
		return
	}
	if m.fillOrder != nil && m.fillOrderReady.Load() {
		if record, ok := m.fillOrder.Lookup(id); ok {
			auth.fillOrderRecord = &record
		}
	}
	if auth.Provider == "copilot" {
		auth.inheritCopilotCatalog(m.auths[id])
	}
	previous := m.auths[id]
	m.indexes.targets.prepareReplacement(id, previous, auth)
	m.indexes.remove(id)
	carryCodexEvidence(m.auths[id], auth)
	// Carry observations only across installations of the same live credential.
	// Incoming snapshots may be stale, and replacements must not inherit them.
	if previous := m.auths[id]; previous != nil && auth.instanceID != "" && auth.instanceID == previous.instanceID && !previous.RuntimeInstanceRetired() {
		auth.codexQuotaObservation = previous.codexQuotaObservation.Clone()
	} else {
		auth.codexQuotaObservation = nil
	}
	normalizeModelStates(auth)
	m.auths[id] = auth
	m.indexes.add(auth, m.currentConfig(), m.auths[strings.TrimSpace(auth.ID)] == auth, m.sessionCleanupPendingLocked(id))
	m.authIndexRevision++
	// Register and Update publish new installations separately. Keep an
	// in-place tier change visible to the same scheduler before unlocking.
	if previous != nil && previous.installationID == auth.installationID && authPriority(previous) != authPriority(auth) && m.scheduler != nil {
		m.scheduler.upsertAuthState(auth.Clone())
	}
}

// removeAuthLocked atomically removes an auth and its Manager index entries.
// The caller must hold m.mu for writing.
func (m *Manager) removeAuthLocked(id string) {
	if m == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	removed := m.auths[id]
	delete(m.auths, id)
	delete(m.errorHistory, id)
	m.responseModelStats.mu.Lock()
	delete(m.responseModelStats.auths, id)
	m.responseModelStats.mu.Unlock()
	m.indexes.remove(id)
	m.indexes.targets.remove(id)
	m.indexes.removeViews(id)
	m.removeAPIKeyModelAliasForAuthLocked(removed)
	m.authIndexRevision++
}

func (m *Manager) installPersistedDependencyAuthLocked(auth *Auth) {
	if m == nil || auth == nil || strings.TrimSpace(auth.ID) == "" || m.auths[auth.ID] != nil {
		return
	}
	m.indexes.relations.store(auth)
	m.indexes.relations.replace(auth)
	m.authIndexRevision++
}

func (m *Manager) removePersistedDependencyAuthLocked(id string) {
	if m == nil || strings.TrimSpace(id) == "" || m.auths[id] != nil {
		return
	}
	m.indexes.relations.removeStored(id)
	m.indexes.relations.removeDependency(id)
	m.indexes.relations.removeIdentity(id)
	m.authIndexRevision++
}

func (idx *credentialRelations) replace(auth *Auth) {
	id := strings.TrimSpace(auth.ID)
	if authRelevantToChatGPTWebDependencyIndex(auth) {
		idx.addDependency(auth)
	} else {
		idx.removeDependency(id)
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		idx.addIdentity(auth)
	} else {
		idx.removeIdentity(id)
	}
}

func (idx *credentialRelations) invalidate(deleted *Auth) {
	if authRelevantToChatGPTWebDependencyIndex(deleted) {
		idx.complete = false
	}
	if deleted != nil && strings.EqualFold(strings.TrimSpace(deleted.Provider), chatgptwebauth.Provider) {
		idx.identitiesComplete = false
	}
}
