package auth

import (
	"context"
	"errors"
	"sort"
	"strings"
)

var ErrAuthMaintenanceBusy = errors.New("credential is already in maintenance")

type authMaintenanceContextKey struct{}

type AuthMaintenanceTarget struct {
	ID         string
	Name       string
	InstanceID string
}

// SnapshotMaintenanceTargets retains no credential secrets for queued work.
// A nil ID list selects all runtime credentials for the provider.
func (m *Manager) SnapshotMaintenanceTargets(provider string, ids []string) []AuthMaintenanceTarget {
	return m.readCredentials().snapshotMaintenanceTargets(provider, ids)
}

func (view credentialReader) snapshotMaintenanceTargets(provider string, ids []string) []AuthMaintenanceTarget {
	if view.directory == nil {
		return nil
	}
	view.guard.RLock()
	defer view.guard.RUnlock()
	if ids == nil {
		ids = make([]string, 0, view.directory.count())
		for id, a := range view.directory.all {
			if a != nil && strings.EqualFold(a.Provider, provider) {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
	}
	seen := map[string]bool{}
	var result []AuthMaintenanceTarget
	for _, id := range ids {
		a := view.directory.get(id)
		if a == nil || seen[id] || !strings.EqualFold(a.Provider, provider) {
			continue
		}
		for _, member := range view.directory.maintenanceGroupLocked(a) {
			seen[member.ID] = true
		}
		name := a.FileName
		if name == "" {
			name = id
		}
		result = append(result, AuthMaintenanceTarget{ID: id, Name: name, InstanceID: a.instanceID})
	}
	return result
}

func (d *credentialDirectory) maintenanceGroupLocked(current *Auth) []*Auth {
	group := []*Auth{current}
	seen := map[string]bool{current.ID: true}
	for _, key := range d.indexes.relations.identityKeys[current.ID] {
		for id := range d.indexes.relations.identityOwners[key] {
			if seen[id] {
				continue
			}
			seen[id] = true
			if candidate := d.records[id]; candidate != nil && ChatGPTWebCredentialIdentityConflict(current, candidate) {
				group = append(group, candidate)
			}
		}
	}
	return group
}

func (d *credentialDirectory) selectionBlockedLocked(id string) bool {
	return d.sessionCleanupPendingLocked(id) || d.maintenance[id] != nil
}

// An already-admitted request may finish nested work such as a 401 refresh.
// Maintenance must block new work, not turn an existing request into a failure.
func (m *Manager) authExecutionBlockedLocked(ctx context.Context, auth *Auth) bool {
	if m.credentials.sessionCleanupPendingLocked(auth.ID) {
		return true
	}
	if m.credentials.maintenance[auth.ID] == nil {
		return false
	}
	return ctx == nil || ctx.Err() != nil || auth.instanceState == nil || ctx.Value(runtimeAuthInstanceContextKey{}) != auth.instanceState
}

// AuthMaintenanceActive exposes only the transient scheduling gate, never a
// persisted disabled flag. Existing execution results must still be recorded.
func (m *Manager) AuthMaintenanceActive(id string) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.credentials.maintenance[id] != nil
}

// RunAuthMaintenance reserves the selected credential and its related
// identities, then drains admitted requests before invoking run. Removing
// the credential, changing the store, or retiring the executor cancels the
// operation. Completion restores only scheduling eligibility.
func (m *Manager) RunAuthMaintenance(ctx context.Context, id string, run func(context.Context, *Auth, ProviderExecutor) error) error {
	return m.runMaintenance(ctx, maintenanceSelection{id: id}, run)
}

// A queued operation carries the selected instance and storage generation.
// An immediate RunAuthMaintenance call selects the current binding instead.
type maintenanceSelection struct {
	id, instance string
	store        <-chan struct{}
}

type maintenanceAction func(context.Context, *Auth, ProviderExecutor) error

func (m *Manager) runMaintenance(ctx context.Context, selection maintenanceSelection, run maintenanceAction) error {
	if m == nil || run == nil {
		return errors.New("maintenance is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	reservation, err := m.reserveMaintenance(ctx, selection)
	if err != nil {
		return err
	}
	defer m.releaseMaintenance(reservation)
	if err := reservation.wait(); err != nil {
		return err
	}
	auth, err := m.maintenanceCredential(reservation)
	if err != nil {
		return err
	}
	leaseCtx, release, active := auth.BeginRuntimeExecution(context.WithValue(reservation.call.ctx, authMaintenanceContextKey{}, auth.instanceState))
	if !active {
		return runtimeAuthInstanceRetiredError()
	}
	defer release()
	resolved, err := m.ResolveProxyAuth(leaseCtx, auth)
	if err != nil {
		return err
	}
	// A resolver can complete after cancellation. Never enter a provider with
	// a retired credential, storage scope or executor after this wait.
	if err := reservation.err(); err != nil {
		return err
	}
	if err := leaseCtx.Err(); err != nil {
		return err
	}
	if err := run(leaseCtx, resolved, reservation.call.executor); err != nil {
		return err
	}
	if err := leaseCtx.Err(); err != nil {
		return err
	}
	return reservation.err()
}

// These handles are enough to block admission and restore the latest state.
// No credential contents are retained while waiting for the group to drain.
type maintenanceMember struct {
	id    string
	state *authInstanceState
	idle  <-chan struct{}
}

type authMaintenanceState struct {
	id, instance, provider string
	target                 *authInstanceState
	members                []maintenanceMember
	call                   *maintenanceCall
	store                  context.Context
	stopStore              func() bool
}

func (r *authMaintenanceState) err() error {
	if r.store != nil && r.store.Err() != nil {
		return context.Canceled
	}
	return r.call.ctx.Err()
}

func (r *authMaintenanceState) wait() error {
	for _, member := range r.members {
		if member.idle != nil {
			select {
			case <-r.call.ctx.Done():
				return r.call.ctx.Err()
			case <-member.idle:
			}
		}
	}
	return r.err()
}

// Directory and scheduler change under the same credential lock. Binding
// admission uses a separate lifecycle lock and never invokes the provider.
func (m *Manager) reserveMaintenance(ctx context.Context, selection maintenanceSelection) (*authMaintenanceState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if selection.store != nil && (m.storage.lifetime == nil || selection.store != m.storage.lifetime.Done()) {
		return nil, context.Canceled
	}
	id, instance := selection.id, selection.instance
	d := &m.credentials
	current := d.get(id)
	if current == nil || current.RuntimeInstanceRetired() || d.sessionCleanupPendingLocked(id) ||
		(instance != "" && current.instanceID != instance) {
		return nil, runtimeAuthInstanceRetiredError()
	}
	group := d.maintenanceGroupLocked(current)
	for _, member := range group {
		if d.maintenance[member.ID] != nil || d.sessionCleanupPendingLocked(member.ID) {
			return nil, ErrAuthMaintenanceBusy
		}
	}
	key := executorKeyFromAuth(current)
	call, err := m.executors.admitMaintenance(ctx, key)
	if err != nil {
		return nil, err
	}
	r := &authMaintenanceState{
		id: current.ID, instance: current.instanceID, target: current.instanceState,
		provider: key, call: call, store: m.storage.lifetime,
		members: make([]maintenanceMember, 0, len(group)),
	}
	if r.store != nil {
		r.stopStore = context.AfterFunc(r.store, call.cancel)
	}
	d.blockMaintenanceLocked(group, r, m.scheduler)
	return r, nil
}

func (d *credentialDirectory) blockMaintenanceLocked(group []*Auth, r *authMaintenanceState, scheduler *authScheduler) {
	if d.maintenance == nil {
		d.maintenance = make(map[string]*authMaintenanceState)
	}
	for _, auth := range group {
		member := maintenanceMember{id: auth.ID, state: auth.instanceState}
		d.maintenance[member.id] = r
		if state := member.state; state != nil {
			state.mu.Lock()
			state.maintenance = true
			member.idle = state.executionsIdle
			state.mu.Unlock()
		}
		r.members = append(r.members, member)
		if scheduler != nil {
			scheduler.blockAuth(member.id)
		}
	}
}

func (m *Manager) maintenanceCredential(r *authMaintenanceState) (*Auth, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d := &m.credentials
	current := d.get(r.id)
	if current == nil || current.instanceState != r.target || current.instanceID != r.instance ||
		current.RuntimeInstanceRetired() || d.maintenance[r.id] != r || d.sessionCleanupPendingLocked(r.id) ||
		m.storage.lifetime != r.store || executorKeyFromAuth(current) != r.provider {
		return nil, runtimeAuthInstanceRetiredError()
	}
	return current.Clone(), nil
}

func (m *Manager) releaseMaintenance(r *authMaintenanceState) {
	if r.stopStore != nil {
		r.stopStore()
	}
	m.mu.Lock()
	m.credentials.unblockMaintenanceLocked(r, m.scheduler)
	m.mu.Unlock()
	for _, member := range r.members {
		m.queueRefreshReschedule(member.id)
	}
	m.executors.finishMaintenance(r.provider, r.call)
}

func (d *credentialDirectory) unblockMaintenanceLocked(r *authMaintenanceState, scheduler *authScheduler) {
	for _, member := range r.members {
		if state := member.state; state != nil {
			state.mu.Lock()
			state.maintenance = false
			state.mu.Unlock()
		}
		if d.maintenance[member.id] != r {
			continue
		}
		delete(d.maintenance, member.id)
		if scheduler != nil && !d.sessionCleanupPendingLocked(member.id) {
			var latest *Auth
			if a := d.get(member.id); a != nil {
				latest = a.Clone()
			}
			scheduler.unblockAuth(member.id, latest)
		}
	}
}
