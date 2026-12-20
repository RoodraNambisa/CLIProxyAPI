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

func (m *Manager) removeChatGPTWebIdentityIndexLocked(id string) {
	for _, key := range m.chatGPTWebIdentityKeysByID[id] {
		ids := m.chatGPTWebIdentityIDs[key]
		delete(ids, id)
		if len(ids) == 0 {
			delete(m.chatGPTWebIdentityIDs, key)
		}
	}
	delete(m.chatGPTWebIdentityKeysByID, id)
}

func (m *Manager) addChatGPTWebIdentityIndexLocked(auth *Auth) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	id := strings.TrimSpace(auth.ID)
	m.removeChatGPTWebIdentityIndexLocked(id)
	keys := chatGPTWebIdentityIndexKeys(auth)
	if len(keys) == 0 {
		return
	}
	m.chatGPTWebIdentityKeysByID[id] = keys
	for _, key := range keys {
		addIDToDependencySet(m.chatGPTWebIdentityIDs, key, id)
	}
}

func (m *Manager) installPersistedAuthIndexLocked(auth *Auth) {
	if m == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	m.persistedAuthsByID[strings.TrimSpace(auth.ID)] = auth.Clone()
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
	m.installPersistedAuthIndexLocked(auth)
	m.persistedAuthRevision++
	if m.auths[id] == nil {
		if authRelevantToChatGPTWebDependencyIndex(auth) {
			m.addDependencyAuthIndexLocked(auth)
		} else {
			m.removeDependencyAuthIndexLocked(id)
		}
		if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
			m.addChatGPTWebIdentityIndexLocked(auth)
		} else {
			m.removeChatGPTWebIdentityIndexLocked(id)
		}
	}
	m.authIndexRevision++
	m.mu.Unlock()
}

func (m *Manager) removePersistedAuthIndexLocked(id string) {
	if m == nil {
		return
	}
	id = strings.TrimSpace(id)
	delete(m.persistedAuthsByID, id)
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
	m.removePersistedAuthIndexLocked(id)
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

func (m *Manager) removeDependencyAuthIndexLocked(id string) {
	indexed := m.dependencyAuthsByID[id]
	if indexed == nil {
		return
	}
	if strings.EqualFold(strings.TrimSpace(indexed.Provider), "codex") {
		removeIDFromDependencySet(m.dependencySourceIDs, ChatGPTWebCredentialUID(indexed), id)
	}
	removeIDFromDependencySet(m.dependencyDependentIDs, ChatGPTWebLinkedSourceUID(indexed), id)
	delete(m.dependencyAuthsByID, id)
}

func (m *Manager) addDependencyAuthIndexLocked(auth *Auth) {
	if !authRelevantToChatGPTWebDependencyIndex(auth) {
		return
	}
	id := strings.TrimSpace(auth.ID)
	m.removeDependencyAuthIndexLocked(id)
	m.dependencyAuthsByID[id] = auth.Clone()
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		addIDToDependencySet(m.dependencySourceIDs, ChatGPTWebCredentialUID(auth), id)
	}
	addIDToDependencySet(m.dependencyDependentIDs, ChatGPTWebLinkedSourceUID(auth), id)
}

func (m *Manager) removeAuthIndexesLocked(id string) {
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	m.removeProviderSchedulingIndexesLocked(id)
	delete(m.chatGPTWebImageBlockedIDs, id)
	m.removeChatGPTWebImageQuotaCheckLocked(id)
	if pathKey := m.backingPathByAuthID[id]; pathKey != "" {
		if ids := m.backingPathAuthIDs[pathKey]; ids != nil {
			delete(ids, id)
			if len(ids) == 0 {
				delete(m.backingPathAuthIDs, pathKey)
			}
		}
		delete(m.backingPathByAuthID, id)
	}
	if providerKey := m.providerByAuthID[id]; providerKey != "" {
		if ids := m.providerAuthIDs[providerKey]; ids != nil {
			delete(ids, id)
			if len(ids) == 0 {
				delete(m.providerAuthIDs, providerKey)
			}
		}
		delete(m.providerByAuthID, id)
	}
	if index := m.authIndexesByID[id]; index != "" {
		removeIDFromDependencySet(m.authIDsByIndex, index, id)
	}
	delete(m.authIndexesByID, id)
	for _, key := range m.managedFileKeysByAuthID[id] {
		removeIDFromDependencySet(m.managedFileAuthIDs, key, id)
	}
	delete(m.managedFileKeysByAuthID, id)
	delete(m.authPlanTypesByID, id)
	m.removeDependencyAuthIndexLocked(id)
	m.removeChatGPTWebIdentityIndexLocked(id)
}

func (m *Manager) addAuthIndexesLocked(auth *Auth, cfg *internalconfig.Config) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	id := strings.TrimSpace(auth.ID)
	if m.auths[id] != auth {
		// A non-canonical runtime key cannot be retrieved by the trimmed ID.
		m.credentialTargets.incomplete = true
	}
	if index := strings.TrimSpace(auth.Index); index != "" {
		m.authIndexesByID[id] = index
		addIDToDependencySet(m.authIDsByIndex, index, id)
	}
	if keys := authManagedFileIndexKeys(auth); len(keys) > 0 {
		m.managedFileKeysByAuthID[id] = keys
		for _, key := range keys {
			addIDToDependencySet(m.managedFileAuthIDs, key, id)
		}
	}
	if planType := strings.TrimSpace(internalcodex.EffectivePlanType(auth.Metadata)); planType != "" {
		m.authPlanTypesByID[id] = planType
	}
	if providerKey := strings.ToLower(strings.TrimSpace(auth.Provider)); providerKey != "" {
		ids := m.providerAuthIDs[providerKey]
		if ids == nil {
			ids = make(map[string]struct{})
			m.providerAuthIDs[providerKey] = ids
		}
		ids[id] = struct{}{}
		m.providerByAuthID[id] = providerKey
	}
	m.addProviderSchedulingIndexesLocked(auth)
	if pathKey := authBackingPathKey(auth, cfg); pathKey != "" {
		ids := m.backingPathAuthIDs[pathKey]
		if ids == nil {
			ids = make(map[string]struct{})
			m.backingPathAuthIDs[pathKey] = ids
		}
		ids[id] = struct{}{}
		m.backingPathByAuthID[id] = pathKey
	}
	if authRelevantToChatGPTWebDependencyIndex(auth) {
		m.addDependencyAuthIndexLocked(auth)
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		m.addChatGPTWebIdentityIndexLocked(auth)
	}
	m.updateManagementAuthCatalogLocked(auth)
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
	m.credentialTargets.prepareReplacement(id, previous, auth)
	m.removeAuthIndexesLocked(id)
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
	m.addAuthIndexesLocked(auth, m.currentConfig())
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
	m.removeAuthIndexesLocked(id)
	m.credentialTargets.remove(id)
	m.removeManagementAuthCatalogLocked(id)
	m.removeAPIKeyModelAliasForAuthLocked(removed)
	m.authIndexRevision++
}

func (m *Manager) installPersistedDependencyAuthLocked(auth *Auth) {
	if m == nil || auth == nil || strings.TrimSpace(auth.ID) == "" || m.auths[auth.ID] != nil {
		return
	}
	m.installPersistedAuthIndexLocked(auth)
	if authRelevantToChatGPTWebDependencyIndex(auth) {
		m.addDependencyAuthIndexLocked(auth)
	} else {
		m.removeDependencyAuthIndexLocked(auth.ID)
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		m.addChatGPTWebIdentityIndexLocked(auth)
	}
	m.authIndexRevision++
}

func (m *Manager) removePersistedDependencyAuthLocked(id string) {
	if m == nil || strings.TrimSpace(id) == "" || m.auths[id] != nil {
		return
	}
	m.removePersistedAuthIndexLocked(id)
	m.removeDependencyAuthIndexLocked(id)
	m.removeChatGPTWebIdentityIndexLocked(id)
	m.authIndexRevision++
}

func (m *Manager) rebuildBackingPathIndexLocked(cfg *internalconfig.Config) {
	m.backingPathAuthIDs = make(map[string]map[string]struct{})
	m.backingPathByAuthID = make(map[string]string)
	m.backingPathAuthDir = ""
	if cfg != nil {
		m.backingPathAuthDir = strings.TrimSpace(cfg.AuthDir)
	}
	for _, auth := range m.auths {
		if auth == nil || strings.TrimSpace(auth.ID) == "" {
			continue
		}
		if pathKey := authBackingPathKey(auth, cfg); pathKey != "" {
			ids := m.backingPathAuthIDs[pathKey]
			if ids == nil {
				ids = make(map[string]struct{})
				m.backingPathAuthIDs[pathKey] = ids
			}
			ids[auth.ID] = struct{}{}
			m.backingPathByAuthID[auth.ID] = pathKey
		}
	}
	m.authIndexRevision++
}
