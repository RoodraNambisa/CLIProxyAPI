package auth

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// RoutingDiagnostics returns a read-only availability snapshot for one
// provider/model shard without cloning credential material.
func (m *Manager) RoutingDiagnostics(provider, model string, now time.Time) RoutingDiagnosticsSnapshot {
	if m == nil || m.scheduler == nil {
		return RoutingDiagnosticsSnapshot{
			Provider:   strings.ToLower(strings.TrimSpace(provider)),
			Model:      canonicalModelKey(model),
			Priorities: make([]RoutingPriorityDiagnostics, 0),
		}
	}
	return m.scheduler.RoutingDiagnostics(provider, model, now)
}

func isBuiltInSelector(selector Selector) bool {
	switch selector.(type) {
	case *RoundRobinSelector, *FillFirstSelector, *RandomSelector, *WeightedRoundRobinSelector:
		return true
	default:
		return false
	}
}

func (m *Manager) syncSchedulerFromSnapshot(auths []*Auth) {
	if m == nil || m.scheduler == nil {
		return
	}
	m.scheduler.rebuild(auths)
}

func (m *Manager) syncScheduler() {
	if m == nil || m.scheduler == nil {
		return
	}
	m.syncSchedulerFromSnapshot(m.snapshotAuths())
}

const (
	schedulerRouteRefreshInterval   = 30 * time.Second
	schedulerRouteRefreshMaxEntries = 1024
)

// refreshSchedulerRoute repairs only auth entries whose registered model set
// is newer than the scheduler snapshot. A pick failure caused by cooldown or
// request saturation is not evidence that every credential changed, so it must
// not trigger a full credential clone and rebuild.
func (m *Manager) refreshSchedulerRoute(providers []string, model string) {
	if m == nil || m.scheduler == nil {
		return
	}
	providerKeys := normalizeProviderKeys(providers)
	modelKey := canonicalModelKey(model)
	if len(providerKeys) == 0 || modelKey == "" {
		return
	}
	sort.Strings(providerKeys)
	key := strings.Join(providerKeys, ",") + ":" + modelKey
	registryRef := registry.GetGlobalRegistry()
	registeredProviders := registryRef.GetModelProviders(modelKey)
	registeredProviderSet := make(map[string]struct{}, len(registeredProviders))
	for _, providerKey := range registeredProviders {
		registeredProviderSet[strings.ToLower(strings.TrimSpace(providerKey))] = struct{}{}
	}
	providerRegistered := false
	for _, providerKey := range providerKeys {
		if _, ok := registeredProviderSet[providerKey]; ok {
			providerRegistered = true
			break
		}
	}
	if !providerRegistered {
		return
	}

	m.schedulerRouteRefreshMu.Lock()
	defer m.schedulerRouteRefreshMu.Unlock()
	now := time.Now()
	if refreshedAt := m.schedulerRouteRefreshedAt[key]; !refreshedAt.IsZero() && now.Sub(refreshedAt) < schedulerRouteRefreshInterval {
		return
	}

	supported := m.scheduler.authIDsSupportingModel(providerKeys, modelKey)
	candidates := make([]string, 0)
	m.mu.RLock()
	for _, providerKey := range providerKeys {
		for authID := range m.indexes.providers.ids[providerKey] {
			if _, ok := supported[authID]; ok {
				continue
			}
			auth := m.auths[authID]
			if auth == nil || auth.Disabled || m.authSelectionBlockedLocked(authID) {
				continue
			}
			candidates = append(candidates, authID)
		}
	}
	m.mu.RUnlock()
	sort.Strings(candidates)

	refreshed := 0
	for _, authID := range candidates {
		models := registryRef.GetModelsForClient(authID)
		for _, registeredModel := range models {
			if registeredModel != nil && canonicalModelKey(registeredModel.ID) == modelKey {
				m.RefreshSchedulerEntry(authID)
				refreshed++
				break
			}
		}
	}
	m.rememberSchedulerRouteRefreshLocked(key, now)
	if m.schedulerRouteRefreshObserved != nil {
		m.schedulerRouteRefreshObserved(key, refreshed)
	}
}

func (m *Manager) rememberSchedulerRouteRefreshLocked(key string, now time.Time) {
	if m.schedulerRouteRefreshedAt == nil {
		m.schedulerRouteRefreshedAt = make(map[string]time.Time)
	}
	for cachedKey, refreshedAt := range m.schedulerRouteRefreshedAt {
		if refreshedAt.IsZero() || now.Sub(refreshedAt) >= schedulerRouteRefreshInterval {
			delete(m.schedulerRouteRefreshedAt, cachedKey)
		}
	}
	if _, exists := m.schedulerRouteRefreshedAt[key]; !exists && len(m.schedulerRouteRefreshedAt) >= schedulerRouteRefreshMaxEntries {
		oldestKey := ""
		var oldestAt time.Time
		for cachedKey, refreshedAt := range m.schedulerRouteRefreshedAt {
			if oldestKey == "" || refreshedAt.Before(oldestAt) {
				oldestKey = cachedKey
				oldestAt = refreshedAt
			}
		}
		delete(m.schedulerRouteRefreshedAt, oldestKey)
	}
	m.schedulerRouteRefreshedAt[key] = now
}

func (m *Manager) snapshotAuths() []*Auth {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Auth, 0, len(m.auths))
	for _, a := range m.auths {
		out = append(out, a.Clone())
	}
	return out
}

// RefreshSchedulerEntry re-upserts a single auth into the scheduler so that its
// supportedModelSet is rebuilt from the current global model registry state.
// This must be called after models have been registered for a newly added auth,
// because the initial scheduler.upsertAuth during Register/Update runs before
// registerModelsForAuth and therefore snapshots an empty model set.
func (m *Manager) RefreshSchedulerEntry(authID string) {
	if m == nil || m.scheduler == nil || authID == "" {
		return
	}
	m.mu.RLock()
	auth, ok := m.auths[authID]
	if !ok || auth == nil {
		m.mu.RUnlock()
		return
	}
	// Keep the same manager-to-scheduler lock order as result settlement.
	// A metadata update can invalidate a credential without replacing its
	// installation. Publishing a snapshot after unlocking could revive it.
	m.scheduler.upsertAuth(auth.Clone())
	m.mu.RUnlock()
}

// ClearModelCooldownByReason resets one model state only when it was created
// for the supplied quota reason. Other model failures remain untouched.
func (m *Manager) ClearModelCooldownByReason(ctx context.Context, authID, model, reason string) bool {
	if m == nil || strings.TrimSpace(authID) == "" || strings.TrimSpace(model) == "" || strings.TrimSpace(reason) == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	unlockMutation, errLock := m.lockAuthIDMutationContext(context.WithoutCancel(ctx), authID)
	if errLock != nil {
		logEntryWithRequestID(ctx).WithField("auth_id", authID).Warnf("failed to lock model cooldown mutation: %v", errLock)
		return false
	}
	defer unlockMutation()

	modelKey := canonicalModelKey(model)
	reason = strings.TrimSpace(reason)
	var persistAuth *Auth
	now := time.Now()

	m.mu.Lock()
	auth := m.auths[authID]
	if clearModelCooldownByReasonOnAuth(auth, modelKey, reason, now) {
		persistAuth = auth
		m.updateManagementAuthCatalogLocked(auth)
	}
	m.mu.Unlock()
	if persistAuth == nil {
		return false
	}

	m.syncCooldownStatus(authID)
	snapshot, errPersist := m.snapshotCurrentAuthForPersistenceLocked(ctx, persistAuth)
	if errPersist != nil {
		logEntryWithRequestID(ctx).WithField("auth_id", authID).Warnf("failed to persist cleared model cooldown: %v", errPersist)
	}
	if m.scheduler != nil && snapshot != nil {
		m.RefreshSchedulerEntry(snapshot.ID)
	}
	registry.GetGlobalRegistry().ClearModelQuotaExceeded(authID, model)
	registry.GetGlobalRegistry().ResumeClientModel(authID, model)
	return true
}

func clearModelCooldownByReasonOnAuth(auth *Auth, modelKey, reason string, now time.Time) bool {
	if auth == nil {
		return false
	}
	for stateModel, state := range auth.ModelStates {
		if state == nil || canonicalModelKey(stateModel) != modelKey || !strings.EqualFold(strings.TrimSpace(state.Quota.Reason), reason) {
			continue
		}
		resetModelState(state, now)
		updateAggregatedAvailability(auth, now)
		if !hasModelError(auth, now) && !hasActiveAuthWideCooldown(auth, now) {
			auth.LastError = nil
			auth.StatusMessage = ""
			auth.Status = StatusActive
		}
		auth.UpdatedAt = now
		return true
	}
	return false
}

// ReconcileRegistryModelStates aligns per-model runtime state with the current
// registry snapshot for one auth.
//
// Supported models are reset to a clean state because re-registration already
// cleared the registry-side cooldown/suspension snapshot. ModelStates for
// models that are no longer present in the registry are pruned entirely so
// renamed/removed models cannot keep auth-level status stale.
func (m *Manager) ReconcileRegistryModelStates(ctx context.Context, authID string) {
	m.reconcileRegistryModelStates(ctx, authID, nil, true)
}

// PruneRegistryModelStates removes state for models that are no longer
// registered while preserving state for overlapping model IDs.
func (m *Manager) PruneRegistryModelStates(ctx context.Context, authID string) {
	m.reconcileRegistryModelStates(ctx, authID, nil, false)
}

// ReconcileRegistryModelStatesIfCurrent aligns model state only when expected
// still identifies the current auth installation.
func (m *Manager) ReconcileRegistryModelStatesIfCurrent(ctx context.Context, expected *Auth) bool {
	if expected == nil {
		return false
	}
	return m.reconcileRegistryModelStates(ctx, expected.ID, expected, true)
}

// PruneRegistryModelStatesIfCurrent prunes model state only when expected still
// identifies the current auth installation.
func (m *Manager) PruneRegistryModelStatesIfCurrent(ctx context.Context, expected *Auth) bool {
	if expected == nil {
		return false
	}
	return m.reconcileRegistryModelStates(ctx, expected.ID, expected, false)
}

func (m *Manager) reconcileRegistryModelStates(ctx context.Context, authID string, expected *Auth, resetSupported bool) bool {
	if m == nil || authID == "" {
		return false
	}

	supportedModels := registry.GetGlobalRegistry().GetModelsForClient(authID)
	// A prefixed or aliased Codex route may record cooldowns under its upstream ID.
	keepCodexUpstreams := !resetSupported && expected != nil && strings.EqualFold(strings.TrimSpace(expected.Provider), "codex")
	supported := make(map[string]struct{}, len(supportedModels))
	for _, model := range supportedModels {
		if model == nil {
			continue
		}
		modelKey := canonicalModelKey(model.ID)
		if modelKey == "" {
			continue
		}
		supported[modelKey] = struct{}{}
		if keepCodexUpstreams && model.UpstreamID != "" {
			supported[canonicalModelKey(model.UpstreamID)] = struct{}{}
		}
	}

	var (
		snapshot    *Auth
		persistAuth *Auth
	)
	now := time.Now()

	m.mu.Lock()
	auth, ok := m.auths[authID]
	if expected != nil && !requestPreparationMatchesCurrent(auth, expected) {
		m.mu.Unlock()
		return false
	}
	if ok && auth != nil && len(auth.ModelStates) > 0 {
		changed := false
		for modelKey, state := range auth.ModelStates {
			baseModel := canonicalModelKey(modelKey)
			if baseModel == "" {
				baseModel = strings.TrimSpace(modelKey)
			}
			if _, supportedModel := supported[baseModel]; !supportedModel {
				// Drop state for models that disappeared from the current registry
				// snapshot. Keeping them around leaks stale errors into auth-level
				// status, management output, and websocket fallback checks.
				delete(auth.ModelStates, modelKey)
				changed = true
				continue
			}
			if !resetSupported || state == nil {
				continue
			}
			if modelStateIsClean(state) {
				continue
			}
			resetModelState(state, now)
			changed = true
		}
		if len(auth.ModelStates) == 0 {
			auth.ModelStates = nil
		}
		if changed {
			updateAggregatedAvailability(auth, now)
			if !hasModelError(auth, now) {
				auth.LastError = nil
				auth.StatusMessage = ""
				auth.Status = StatusActive
			}
			auth.UpdatedAt = now
			persistAuth = auth
			m.updateManagementAuthCatalogLocked(auth)
		}
	}
	m.mu.Unlock()

	if persistAuth != nil {
		var errPersist error
		snapshot, errPersist = m.snapshotCurrentAuthForPersistence(ctx, persistAuth)
		if errPersist != nil {
			logEntryWithRequestID(ctx).WithField("auth_id", persistAuth.ID).Warnf("failed to persist auth changes during model state reconciliation: %v", errPersist)
		}
	}

	if m.scheduler != nil && snapshot != nil {
		m.RefreshSchedulerEntry(snapshot.ID)
	}
	return true
}
