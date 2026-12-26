package auth

import (
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// credentialReader is a short-lived read projection. It cannot schedule work,
// publish to the store, read transport credentials from an executor or
// acquire the manager's write lock. No extra lock or full-directory copy is
// needed. The existing Manager API delegates reads here for SDK compatibility.
type credentialReader struct {
	guard interface {
		RLock()
		RUnlock()
	}
	directory *credentialDirectory
}

func (m *Manager) readCredentials() credentialReader {
	if m == nil {
		return credentialReader{}
	}
	return credentialReader{guard: &m.mu, directory: &m.credentials}
}

// credentialDirectory owns live membership, derived indexes and invalidation.
// Manager.mu also protects the scheduling and lifecycle changes that have to
// commit alongside this directory. A directory operation never acquires the
// manager lock or invokes a hook, executor, storage backend or scheduler.
type credentialDirectory struct {
	maintenance   map[string]*authMaintenanceState
	records       map[string]*Auth
	indexes       credentialIndexes
	cleanups      sessionCleanups
	revision      uint64
	webMembership uint64 // changes only for Web target changes or a full directory replacement

	// Runtime-only status changes must not invalidate the durable identity view.
	persistedRevision uint64
}

func newCredentialDirectory() credentialDirectory {
	return credentialDirectory{records: make(map[string]*Auth), indexes: newCredentialIndexes()}
}

// Read operations borrow records under the caller's lock. Clone before
// returning mutable state to a client or passing it to an asynchronous job.
func (d *credentialDirectory) get(id string) *Auth { return d.records[id] }
func (d *credentialDirectory) lookup(id string) (*Auth, bool) {
	a, ok := d.records[id]
	return a, ok
}
func (d *credentialDirectory) count() int { return len(d.records) }
func (d *credentialDirectory) all(yield func(string, *Auth) bool) {
	for id, a := range d.records {
		if !yield(id, a) {
			return
		}
	}
}

func (d *credentialDirectory) installLocked(id string, next *Auth, cfg *config.Config) *Auth {
	previous := d.records[id]
	if webMembershipChanged(previous, next) {
		d.webMembership++
	}
	if next.Provider == "copilot" {
		next.inheritCopilotCatalog(previous)
	}
	d.indexes.targets.prepareReplacement(id, previous, next)
	d.indexes.remove(id)
	carryCodexEvidence(previous, next)
	// Incoming snapshots may be stale. Only the same live instance can
	// retain observed quota, even if the filename and public ID are reused.
	if previous != nil && next.instanceID != "" && next.instanceID == previous.instanceID && !previous.RuntimeInstanceRetired() {
		next.codexQuotaObservation = previous.codexQuotaObservation.Clone()
	} else {
		next.codexQuotaObservation = nil
	}
	normalizeModelStates(next)
	d.records[id] = next
	d.indexes.add(next, cfg, d.records[strings.TrimSpace(next.ID)] == next, d.sessionCleanupPendingLocked(id))
	d.revision++
	return previous
}

func (d *credentialDirectory) removeLocked(id string) *Auth {
	removed := d.records[id]
	if webMembershipChanged(removed, nil) {
		d.webMembership++
	}
	delete(d.records, id)
	d.indexes.remove(id)
	d.indexes.targets.remove(id)
	d.indexes.removeViews(id)
	d.revision++
	return removed
}

func (d *credentialDirectory) savedLocked(id string, auth *Auth) {
	d.rememberPersistedLocked(auth)
	if d.records[id] == nil {
		d.indexes.relations.replace(auth)
	}
	d.revision++
}

func (d *credentialDirectory) rebuildLocked(persisted []*Auth, complete bool, cfg *config.Config) {
	d.publishIndexesLocked(buildManagerAuthIndexState(d.records, persisted, complete, cfg))
}

func (d *credentialDirectory) claimImageChecksLocked(now time.Time, pinned string) []*Auth {
	return d.indexes.images.claim(now, pinned, d.records)
}

func (d *credentialDirectory) routingSnapshotLocked(cfg *config.Config) *modelRoutingSnapshot {
	return buildAPIKeyModelRoutingSnapshot(d.records, cfg)
}

// These projections borrow index buckets for the duration of Manager.mu.
// Callers must not retain or mutate a bucket. Index changes belong here.
func (d *credentialDirectory) providerIDs(provider string) map[string]struct{} {
	return d.indexes.providers.ids[provider]
}

func (d *credentialDirectory) prefixedIDs(provider string) map[string]struct{} {
	return d.indexes.providers.prefixed[provider]
}

func (d *credentialDirectory) retryAggregate(provider string) *providerRequestRetryAggregate {
	return d.indexes.providers.retries[provider]
}

func (d *credentialDirectory) dependentsOf(uid string) map[string]struct{} {
	return d.indexes.relations.dependents[uid]
}

func (d *credentialDirectory) indexFor(id string) string { return d.indexes.byID[id] }
func (d *credentialDirectory) planFor(id string) string  { return d.indexes.plans[id] }
func (d *credentialDirectory) owners(index string) map[string]struct{} {
	return d.indexes.byIndex[index]
}

func (d *credentialDirectory) uniqueOwnerLocked(index, id string) bool {
	ids := d.owners(index)
	_, present := ids[id]
	return present && len(ids) == 1
}

func (d *credentialDirectory) hasBackingRoot(root string) bool {
	return d.indexes.files.root == root
}

func (d *credentialDirectory) rememberPersistedLocked(auth *Auth) {
	d.indexes.relations.store(auth)
	d.persistedRevision++
}

func (d *credentialDirectory) identitiesComplete() bool {
	return d.indexes.relations.identitiesComplete
}

func (d *credentialDirectory) invalidateSnapshotLocked() {
	d.indexes.relations.complete = false
	d.indexes.relations.identitiesComplete = false
}

func (d *credentialDirectory) invalidateDeletedLocked(auth *Auth) {
	d.indexes.relations.invalidate(auth)
}
