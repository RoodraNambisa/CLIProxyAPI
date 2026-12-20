package auth

import (
	"reflect"
	"sort"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

type managerAuthIndexState struct {
	backingPathAuthIDs         map[string]map[string]struct{}
	backingPathByAuthID        map[string]string
	backingPathAuthDir         string
	providerAuthIDs            map[string]map[string]struct{}
	providerByAuthID           map[string]string
	providerPrefixedAuthIDs    map[string]map[string]struct{}
	providerRetryByAuthID      map[string]providerRequestRetryEntry
	providerRetryAggregates    map[string]*providerRequestRetryAggregate
	chatGPTWebImageBlockedIDs  map[string]string
	chatGPTWebImageQuotaChecks map[string]chatGPTWebImageQuotaCheck
	chatGPTWebImageQuotaHeap   chatGPTWebImageQuotaCheckHeap
	chatGPTWebQuotaGeneration  uint64
	authIndexesByID            map[string]string
	authIDsByIndex             map[string]map[string]struct{}
	credentialTargets          credentialTargetIndex
	managedFileAuthIDs         map[string]map[string]struct{}
	managedFileKeysByAuthID    map[string][]string
	managementAuthCatalog      map[string]*Auth
	usageAuthCatalog           map[string]UsageAuthInfo
	authPlanTypesByID          map[string]string
	dependencyAuthsByID        map[string]*Auth
	dependencySourceIDs        map[string]map[string]struct{}
	dependencyDependentIDs     map[string]map[string]struct{}
	dependencyIndexComplete    bool
	chatGPTWebIdentityIDs      map[string]map[string]struct{}
	chatGPTWebIdentityKeysByID map[string][]string
	persistedAuthsByID         map[string]*Auth
	chatGPTWebIdentityComplete bool
}

func newManagerAuthIndexBuilder(auths map[string]*Auth) *Manager {
	return &Manager{
		auths:                      auths,
		backingPathAuthIDs:         make(map[string]map[string]struct{}),
		backingPathByAuthID:        make(map[string]string),
		providerAuthIDs:            make(map[string]map[string]struct{}),
		providerByAuthID:           make(map[string]string),
		providerPrefixedAuthIDs:    make(map[string]map[string]struct{}),
		providerRetryByAuthID:      make(map[string]providerRequestRetryEntry),
		providerRetryAggregates:    make(map[string]*providerRequestRetryAggregate),
		chatGPTWebImageBlockedIDs:  make(map[string]string),
		chatGPTWebImageQuotaChecks: make(map[string]chatGPTWebImageQuotaCheck),
		authIndexesByID:            make(map[string]string),
		authIDsByIndex:             make(map[string]map[string]struct{}),
		managedFileAuthIDs:         make(map[string]map[string]struct{}),
		managedFileKeysByAuthID:    make(map[string][]string),
		managementAuthCatalog:      make(map[string]*Auth),
		usageAuthCatalog:           make(map[string]UsageAuthInfo),
		authPlanTypesByID:          make(map[string]string),
		dependencyAuthsByID:        make(map[string]*Auth),
		dependencySourceIDs:        make(map[string]map[string]struct{}),
		dependencyDependentIDs:     make(map[string]map[string]struct{}),
		chatGPTWebIdentityIDs:      make(map[string]map[string]struct{}),
		chatGPTWebIdentityKeysByID: make(map[string][]string),
		persistedAuthsByID:         make(map[string]*Auth),
	}
}

func buildManagerAuthIndexState(auths map[string]*Auth, persisted []*Auth, complete bool, cfg *internalconfig.Config) managerAuthIndexState {
	if auths == nil {
		auths = make(map[string]*Auth)
	}
	builder := newManagerAuthIndexBuilder(auths)
	for _, auth := range persisted {
		if auth == nil || strings.TrimSpace(auth.ID) == "" {
			continue
		}
		builder.persistedAuthsByID[strings.TrimSpace(auth.ID)] = auth.Clone()
		if authRelevantToChatGPTWebDependencyIndex(auth) {
			builder.addDependencyAuthIndexLocked(auth)
		}
		if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
			builder.addChatGPTWebIdentityIndexLocked(auth)
		}
	}
	if cfg != nil {
		builder.backingPathAuthDir = strings.TrimSpace(cfg.AuthDir)
	}
	for _, auth := range auths {
		if auth == nil || strings.TrimSpace(auth.ID) == "" {
			continue
		}
		builder.addAuthIndexesLocked(auth, cfg)
		if !authRelevantToChatGPTWebDependencyIndex(auth) {
			builder.removeDependencyAuthIndexLocked(auth.ID)
		}
	}
	return managerAuthIndexState{
		backingPathAuthIDs:         builder.backingPathAuthIDs,
		backingPathByAuthID:        builder.backingPathByAuthID,
		backingPathAuthDir:         builder.backingPathAuthDir,
		providerAuthIDs:            builder.providerAuthIDs,
		providerByAuthID:           builder.providerByAuthID,
		providerPrefixedAuthIDs:    builder.providerPrefixedAuthIDs,
		providerRetryByAuthID:      builder.providerRetryByAuthID,
		providerRetryAggregates:    builder.providerRetryAggregates,
		chatGPTWebImageBlockedIDs:  builder.chatGPTWebImageBlockedIDs,
		chatGPTWebImageQuotaChecks: builder.chatGPTWebImageQuotaChecks,
		chatGPTWebImageQuotaHeap:   builder.chatGPTWebImageQuotaHeap,
		chatGPTWebQuotaGeneration:  builder.chatGPTWebQuotaGeneration,
		authIndexesByID:            builder.authIndexesByID,
		authIDsByIndex:             builder.authIDsByIndex,
		credentialTargets:          builder.credentialTargets,
		managedFileAuthIDs:         builder.managedFileAuthIDs,
		managedFileKeysByAuthID:    builder.managedFileKeysByAuthID,
		managementAuthCatalog:      builder.managementAuthCatalog,
		usageAuthCatalog:           builder.usageAuthCatalog,
		authPlanTypesByID:          builder.authPlanTypesByID,
		dependencyAuthsByID:        builder.dependencyAuthsByID,
		dependencySourceIDs:        builder.dependencySourceIDs,
		dependencyDependentIDs:     builder.dependencyDependentIDs,
		dependencyIndexComplete:    complete,
		chatGPTWebIdentityIDs:      builder.chatGPTWebIdentityIDs,
		chatGPTWebIdentityKeysByID: builder.chatGPTWebIdentityKeysByID,
		persistedAuthsByID:         builder.persistedAuthsByID,
		chatGPTWebIdentityComplete: complete,
	}
}

func (m *Manager) applyManagerAuthIndexStateLocked(state managerAuthIndexState) {
	m.backingPathAuthIDs = state.backingPathAuthIDs
	m.backingPathByAuthID = state.backingPathByAuthID
	m.backingPathAuthDir = state.backingPathAuthDir
	m.providerAuthIDs = state.providerAuthIDs
	m.providerByAuthID = state.providerByAuthID
	m.providerPrefixedAuthIDs = state.providerPrefixedAuthIDs
	m.providerRetryByAuthID = state.providerRetryByAuthID
	m.providerRetryAggregates = state.providerRetryAggregates
	m.chatGPTWebImageBlockedIDs = state.chatGPTWebImageBlockedIDs
	m.chatGPTWebImageQuotaChecks = state.chatGPTWebImageQuotaChecks
	m.chatGPTWebImageQuotaHeap = state.chatGPTWebImageQuotaHeap
	m.chatGPTWebQuotaGeneration = state.chatGPTWebQuotaGeneration
	m.authIndexesByID = state.authIndexesByID
	m.authIDsByIndex = state.authIDsByIndex
	state.credentialTargets.keepPendingRechecks(m.credentialTargets, m.auths)
	m.credentialTargets = state.credentialTargets
	m.managedFileAuthIDs = state.managedFileAuthIDs
	m.managedFileKeysByAuthID = state.managedFileKeysByAuthID
	if !reflect.DeepEqual(m.managementAuthCatalog, state.managementAuthCatalog) || !reflect.DeepEqual(m.usageAuthCatalog, state.usageAuthCatalog) {
		m.managementAuthCatalog = state.managementAuthCatalog
		m.usageAuthCatalog = state.usageAuthCatalog
		m.managementCatalogRevision++
	}
	m.authPlanTypesByID = state.authPlanTypesByID
	m.dependencyAuthsByID = state.dependencyAuthsByID
	m.dependencySourceIDs = state.dependencySourceIDs
	m.dependencyDependentIDs = state.dependencyDependentIDs
	m.dependencyIndexComplete = state.dependencyIndexComplete
	m.chatGPTWebIdentityIDs = state.chatGPTWebIdentityIDs
	m.chatGPTWebIdentityKeysByID = state.chatGPTWebIdentityKeysByID
	m.persistedAuthsByID = state.persistedAuthsByID
	m.chatGPTWebIdentityComplete = state.chatGPTWebIdentityComplete
	m.persistedAuthRevision++
	m.authIndexRevision++
}

// rebuildAuthIndexesLocked rebuilds the runtime path index and the dependency
// view. Persisted records are installed first so runtime records win by ID.
// The caller must hold m.mu for writing.
func (m *Manager) rebuildAuthIndexesLocked(persisted []*Auth, complete bool) {
	cfg := m.currentConfig()
	state := buildManagerAuthIndexState(m.auths, persisted, complete, cfg)
	m.applyManagerAuthIndexStateLocked(state)
}

func (m *Manager) replaceAuthsLocked(auths map[string]*Auth, persisted []*Auth, complete bool) {
	if auths == nil {
		auths = make(map[string]*Auth)
	}
	m.auths = auths
	for id := range m.errorHistory {
		if auths[id] == nil {
			delete(m.errorHistory, id)
		}
	}
	m.rebuildAuthIndexesLocked(persisted, complete)
}

// AuthsForBackingPath returns current runtime auth snapshots associated with a
// normalized backing file path. Multiple auths are returned in stable ID order.
func (m *Manager) AuthsForBackingPath(path string) []*Auth {
	if m == nil || strings.TrimSpace(path) == "" {
		return nil
	}
	key := authfileguard.PathIdentity(path)
	if key == "" {
		return nil
	}
	m.mu.RLock()
	ids := m.backingPathAuthIDs[key]
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	auths := make([]*Auth, 0, len(ordered))
	for _, id := range ordered {
		if auth := m.auths[id]; auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	m.mu.RUnlock()
	return auths
}
