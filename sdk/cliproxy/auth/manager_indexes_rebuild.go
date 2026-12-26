package auth

import (
	"reflect"
	"sort"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// credentialIndexes is the complete secondary view of the live credentials.
// The manager publishes it under mu together with the authoritative auth map.
// A rebuild owns a private instance and does not need a scheduler, hooks or I/O.
type credentialIndexes struct {
	files      credentialFiles
	providers  providerIndex
	images     imageQuotaSchedule
	relations  credentialRelations
	byID       map[string]string
	byIndex    map[string]map[string]struct{}
	targets    credentialTargetIndex
	management map[string]*Auth
	usage      map[string]UsageAuthInfo
	revision   uint64
	plans      map[string]string
}

type credentialFiles struct {
	byPath    map[string]map[string]struct{}
	pathByID  map[string]string
	root      string
	byName    map[string]map[string]struct{}
	namesByID map[string][]string
}

type providerIndex struct {
	ids      map[string]map[string]struct{}
	prefixed map[string]map[string]struct{}
	entries  map[string]providerRequestRetryEntry
	retries  map[string]*providerRequestRetryAggregate
}

type imageQuotaSchedule struct {
	blocked    map[string]string
	checks     map[string]chatGPTWebImageQuotaCheck
	queue      chatGPTWebImageQuotaCheckHeap
	generation uint64
}

type credentialRelations struct {
	records            map[string]*Auth
	sources            map[string]map[string]struct{}
	dependents         map[string]map[string]struct{}
	complete           bool
	identityOwners     map[string]map[string]struct{}
	identityKeys       map[string][]string
	persisted          map[string]*Auth
	identitiesComplete bool
}

func newCredentialIndexes() credentialIndexes {
	return credentialIndexes{
		revision: 1,
		files: credentialFiles{
			byPath:    make(map[string]map[string]struct{}),
			pathByID:  make(map[string]string),
			byName:    make(map[string]map[string]struct{}),
			namesByID: make(map[string][]string),
		},
		providers: providerIndex{
			ids:      make(map[string]map[string]struct{}),
			prefixed: make(map[string]map[string]struct{}),
			entries:  make(map[string]providerRequestRetryEntry),
			retries:  make(map[string]*providerRequestRetryAggregate),
		},
		images: imageQuotaSchedule{
			blocked: make(map[string]string),
			checks:  make(map[string]chatGPTWebImageQuotaCheck),
		},
		relations: credentialRelations{
			records:        make(map[string]*Auth),
			sources:        make(map[string]map[string]struct{}),
			dependents:     make(map[string]map[string]struct{}),
			identityOwners: make(map[string]map[string]struct{}),
			identityKeys:   make(map[string][]string),
			persisted:      make(map[string]*Auth),
		},
		byID:       make(map[string]string),
		byIndex:    make(map[string]map[string]struct{}),
		management: make(map[string]*Auth),
		usage:      make(map[string]UsageAuthInfo),
		plans:      make(map[string]string),
	}
}

func buildManagerAuthIndexState(auths map[string]*Auth, persisted []*Auth, complete bool, cfg *internalconfig.Config) credentialIndexes {
	idx := newCredentialIndexes()
	idx.relations.complete = complete
	idx.relations.identitiesComplete = complete
	for _, auth := range persisted {
		if auth == nil || strings.TrimSpace(auth.ID) == "" {
			continue
		}
		idx.relations.store(auth)
		// A stored copy may predate a provider change. Only the runtime
		// credential owns the selected ID's dependency and identity entries.
		if auths[strings.TrimSpace(auth.ID)] == nil {
			idx.relations.replace(auth)
		}
	}
	if cfg != nil {
		idx.files.root = strings.TrimSpace(cfg.AuthDir)
	}
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		idx.add(auth, cfg, auths[strings.TrimSpace(auth.ID)] == auth, false)
	}
	return idx
}

// publishLocked swaps the primary map and its precomputed indexes together.
// Only Manager coordinates effects on scheduling, stores and hooks.
func (d *credentialDirectory) publishLocked(records map[string]*Auth, next credentialIndexes) {
	d.records = records
	d.webMembership++
	d.publishIndexesLocked(next)
}

func (d *credentialDirectory) publishIndexesLocked(next credentialIndexes) {
	old := &d.indexes
	next.targets.keepPendingRechecks(old.targets, d.records)
	// The rebuild may run outside the lock. Account cleanup can begin
	// between the read and this publication.
	for id := range d.cleanups {
		next.images.drop(id)
	}
	next.revision = old.revision
	if !reflect.DeepEqual(old.management, next.management) || !reflect.DeepEqual(old.usage, next.usage) {
		next.revision++
	} else {
		next.management, next.usage = old.management, old.usage
	}
	d.indexes = next
	d.persistedRevision++
	d.revision++
}

// rebuildAuthIndexesLocked rebuilds the runtime path index and the dependency
// view. Persisted records are installed first so runtime records win by ID.
// The caller must hold m.mu for writing.
func (m *Manager) rebuildAuthIndexesLocked(persisted []*Auth, complete bool) {
	m.credentials.rebuildLocked(persisted, complete, m.currentConfig())
}

func (m *Manager) replaceAuthsLocked(auths map[string]*Auth, persisted []*Auth, complete bool) {
	if auths == nil {
		auths = make(map[string]*Auth)
	}
	m.credentials.publishLocked(auths, buildManagerAuthIndexState(auths, persisted, complete, m.currentConfig()))
	for id := range m.outcomes.failures {
		if auths[id] == nil {
			delete(m.outcomes.failures, id)
		}
	}
}

// AuthsForBackingPath returns current runtime auth snapshots associated with a
// normalized backing file path. Multiple auths are returned in stable ID order.
func (m *Manager) AuthsForBackingPath(path string) []*Auth {
	return m.readCredentials().authsForBackingPath(path)
}

func (view credentialReader) authsForBackingPath(path string) []*Auth {
	if view.directory == nil || strings.TrimSpace(path) == "" {
		return nil
	}
	key := authfileguard.PathIdentity(path)
	if key == "" {
		return nil
	}
	view.guard.RLock()
	ids := view.directory.indexes.files.byPath[key]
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
