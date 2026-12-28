package auth

import (
	"context"
	"errors"
	"path/filepath"
	"sort"
	"strings"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/fillorder"
	log "github.com/sirupsen/logrus"
)

// Load resets manager state from the backing store.
func (m *Manager) Load(ctx context.Context) error {
	_, err := m.LoadWithReport(ctx)
	return err
}

// LoadWithReport resets manager state and returns a safe aggregate describing
// records scanned, installed, and skipped by standard stores and manager-level
// credential filtering.
func (m *Manager) LoadWithReport(ctx context.Context) (StoreLoadReport, error) {
	report := StoreLoadReport{}
	if m == nil {
		return report, nil
	}
	m.loadMu.Lock()
	defer m.loadMu.Unlock()

	retirements, report, err := m.loadAndPublish(ctx)
	if err != nil {
		return report, err
	}
	// Callbacks may reenter the store. Release the persistence barrier and
	// dependency mutation lock before notifying retired sessions.
	for id, auth := range retirements.removed {
		m.finishAuthSessionCleanup(id, auth, "auth_reloaded", nil)
	}
	for id, auth := range retirements.replaced {
		m.finishAuthSessionCleanup(id, auth, "auth_replaced", nil)
	}

	return report, nil
}

type loadRetirements struct {
	removed  map[string]*Auth
	replaced map[string]*Auth
}

func (m *Manager) loadAndPublish(ctx context.Context) (loadRetirements, StoreLoadReport, error) {
	var report StoreLoadReport
	if errLock := m.chatGPTWebDependencyMutation.lock(ctx); errLock != nil {
		return loadRetirements{}, report, errLock
	}
	defer m.chatGPTWebDependencyMutation.unlock()
	unlockBarrier, errBarrier := m.writes.exclusive(ctx)
	if errBarrier != nil {
		return loadRetirements{}, report, errBarrier
	}
	defer unlockBarrier()
	store, storeRevision, previous := m.snapshotLoadSource()
	if store == nil {
		return loadRetirements{}, report, nil
	}
	items, report, err := listForReload(ctx, store)
	if err != nil {
		return loadRetirements{}, report, err
	}
	items = deduplicateLoadedChatGPTWebAuths(items)
	for {
		cfg := m.currentConfig()
		loaded := m.prepareCredentialSet(items, previous, cfg)
		if errOrder := m.reconcileLoadedOrder(loaded); errOrder != nil {
			return loadRetirements{}, report, errOrder
		}
		// All derived data belongs to one config generation. If a reload
		// raced projection, repeat from the same store snapshot without I/O
		// against the store or publishing any of the stale indexes.
		schedulerAuths := loadedSchedulerSnapshot(loaded)
		indexState := buildManagerAuthIndexState(loaded, items, true, cfg)
		modelRouting := buildAPIKeyModelRoutingSnapshot(loaded, cfg)
		m.mu.Lock()
		if m.storage.revision != storeRevision {
			m.mu.Unlock()
			return loadRetirements{}, report, errors.New("auth store changed during load")
		}
		if m.currentConfig() != cfg {
			m.mu.Unlock()
			if ctx != nil && ctx.Err() != nil {
				return loadRetirements{}, report, ctx.Err()
			}
			continue
		}
		retired := m.quarantineReplacedLocked(loaded)
		bindings := m.executors.snapshot()
		for _, loadedAuth := range loaded {
			if loadedAuth != nil && loadedAuth.instanceState != nil {
				loadedAuth.bindExecutorOwner(bindings[executorKeyFromAuth(loadedAuth)])
			}
		}
		m.credentials.publishLocked(loaded, indexState)
		m.publishCredentialModelsLocked(modelRouting)
		m.mu.Unlock()
		m.syncSchedulerFromSnapshot(schedulerAuths)
		for id := range retired.removed {
			m.syncCooldownStatus(id)
			m.cleanupRemovedAuthRuntimeStateAfterQuarantine(id)
		}
		report.Loaded = int64(len(loaded))
		report.Scanned = max(report.Scanned, report.Loaded)
		report.Skipped = report.Scanned - report.Loaded
		return retired, report, nil
	}
}

func (m *Manager) snapshotLoadSource() (Store, uint64, map[string]loadAuthInstanceSummary) {
	m.mu.RLock()
	store := m.storage.backend
	storeRevision := m.storage.revision
	previous := make(map[string]loadAuthInstanceSummary, m.credentials.count())
	for id, auth := range m.credentials.all {
		previous[id] = snapshotLoadAuthInstance(auth)
	}
	m.mu.RUnlock()

	return store, storeRevision, previous
}

func listForReload(ctx context.Context, store Store) ([]*Auth, StoreLoadReport, error) {
	if reporting, ok := store.(LoadReportingStore); ok {
		return reporting.ListWithReport(ctx)
	}
	items, err := store.List(ctx)
	count := int64(len(items))
	return items, StoreLoadReport{Scanned: count, Loaded: count}, err
}

func (m *Manager) prepareCredentialSet(items []*Auth, previous map[string]loadAuthInstanceSummary, cfg *internalconfig.Config) map[string]*Auth {
	if cfg == nil {
		cfg = &internalconfig.Config{}
	}
	loaded := make(map[string]*Auth, len(items))
	for _, item := range items {
		if auth := m.prepareLoadedAuth(item, previous, cfg); auth != nil {
			loaded[auth.ID] = auth
		}
	}
	return loaded
}

func (m *Manager) prepareLoadedAuth(auth *Auth, previous map[string]loadAuthInstanceSummary, cfg *internalconfig.Config) *Auth {
	if auth == nil || auth.ID == "" {
		return nil
	}
	if IsRetiredGeminiCLIAuth(auth) {
		WarnRetiredGeminiCLIAuthIgnored()
		return nil
	}
	if authFilePathQuarantined(auth, cfg.AuthDir) {
		return nil
	}
	auth.EnsureIndex()
	// SDK stores can return a clone from a different manager. Reconcile
	// Codex observations only with this manager's live instance below.
	var loadedAuth *Auth
	if strings.EqualFold(auth.Provider, "codex") {
		loadedAuth = auth.CloneWithoutRuntimeInstance()
	} else {
		loadedAuth = auth.Clone()
		// Stores can return a live clone from another manager. Only the
		// equivalence check below may reconnect it to a local instance.
		loadedAuth.instanceState = nil
		loadedAuth.instanceID = ""
	}
	loadedAuth.LastRefreshedAt = loadedAuth.refreshTime()
	normalizeModelStates(loadedAuth)
	if errRules := prepareAuthSettings(loadedAuth); errRules != nil {
		log.WithError(errRules).Warn("auth: skipping credential with invalid local settings")
		return nil
	}
	projectionPath := ""
	if loadedAuth.Attributes != nil {
		projectionPath = strings.TrimSpace(loadedAuth.Attributes["path"])
	}
	if projectionPath == "" {
		projectionPath = strings.TrimSpace(loadedAuth.FileName)
	}
	if projectionPath != "" && loadedAuth.Metadata != nil {
		if errProjection := ApplyFileAuthProjection(loadedAuth, FileAuthProjectionOptions{
			Config:  cfg,
			AuthDir: cfg.AuthDir,
			Path:    projectionPath,
			Now:     loadedAuth.UpdatedAt,
		}); errProjection != nil {
			log.WithError(errProjection).Warnf("auth: skipping %s with invalid file projection", auth.ID)
			return nil
		}
	}
	loadedAuth.EnsureIndex()
	normalizeChatGPTWebDependencyState(loadedAuth)
	stampChatGPTWebCredentialGeneration(loadedAuth)
	applyLifecycleRuntimeState(loadedAuth)
	m.restoreCooldownStatus(loadedAuth)
	loadedAuth.installationID = uuid.NewString()
	loadedAuth.requestRefreshFamilyID = uuid.NewString()
	if existing, ok := previous[auth.ID]; ok && existing.equivalent(loadedAuth) {
		loadedAuth.instanceID = existing.instanceID
		loadedAuth.instanceState = existing.instanceState
	}
	if loadedAuth.instanceID == "" {
		loadedAuth.instanceID = uuid.NewString()
	}
	if loadedAuth.instanceState == nil {
		loadedAuth.instanceState = m.newAuthInstanceState()
	}

	return loadedAuth
}

func (m *Manager) reconcileLoadedOrder(loaded map[string]*Auth) error {
	if m.FillOrderSupported() {
		inputs := make([]fillorder.Input, 0, len(loaded))
		for _, a := range loaded {
			inputs = append(inputs, m.fillOrderInput(a))
		}
		if errOrder := m.order.store.Reconcile(inputs); errOrder != nil {
			return errOrder
		}
		for id, a := range loaded {
			if r, ok := m.order.store.Lookup(id); ok {
				a.fillOrderRecord = &r
			}
		}
	}

	return nil
}

func loadedSchedulerSnapshot(loaded map[string]*Auth) []*Auth {
	schedulerAuths := make([]*Auth, 0, len(loaded))
	for _, auth := range loaded {
		schedulerAuths = append(schedulerAuths, auth.Clone())
	}
	sort.Slice(schedulerAuths, func(i, j int) bool {
		return schedulerAuths[i].ID < schedulerAuths[j].ID
	})

	return schedulerAuths
}

func (m *Manager) quarantineReplacedLocked(loaded map[string]*Auth) loadRetirements {
	removed := make(map[string]*Auth)
	replaced := make(map[string]*Auth)
	for id, auth := range m.credentials.all {
		loadedAuth, ok := loaded[id]
		carryCodexEvidence(auth, loadedAuth)
		if (!ok || loadedAuth == nil) && auth != nil {
			removed[id] = auth.Clone()
		} else if auth != nil && loadedAuth.instanceID != auth.instanceID {
			replaced[id] = auth.Clone()
		}
	}
	for id := range removed {
		m.beginAuthInstanceCleanupLocked(id)
	}
	for id := range replaced {
		m.beginAuthInstanceCleanupLocked(id)
	}

	return loadRetirements{removed: removed, replaced: replaced}
}

func deduplicateLoadedChatGPTWebAuths(items []*Auth) []*Auth {
	if len(items) < 2 {
		return items
	}
	selected := make([]*Auth, 0, len(items))
	byEmail := make(map[string][]int)
	for _, auth := range items {
		email := chatGPTWebRegistrationEmail(auth)
		if email == "" {
			selected = append(selected, auth)
			continue
		}
		index := -1
		for _, candidateIndex := range byEmail[email] {
			if ChatGPTWebCredentialIdentityConflict(selected[candidateIndex], auth) {
				index = candidateIndex
				break
			}
		}
		if index < 0 {
			byEmail[email] = append(byEmail[email], len(selected))
			selected = append(selected, auth)
			continue
		}
		kept := selected[index]
		ignored := auth
		if preferLoadedChatGPTWebAuth(auth, kept, email) {
			selected[index] = auth
			kept, ignored = auth, kept
		}
		log.WithFields(log.Fields{
			"kept_auth_id":    strings.TrimSpace(kept.ID),
			"ignored_auth_id": strings.TrimSpace(ignored.ID),
		}).Warn("ignoring duplicate ChatGPT Web credential during auth reload")
	}
	return selected
}

func preferLoadedChatGPTWebAuth(candidate, current *Auth, email string) bool {
	canonicalName := chatgptwebauth.CredentialFileName(email)
	candidateCanonical := chatGPTWebAuthUsesFileName(candidate, canonicalName)
	currentCanonical := chatGPTWebAuthUsesFileName(current, canonicalName)
	if candidateCanonical != currentCanonical {
		return candidateCanonical
	}
	return strings.ToLower(strings.TrimSpace(candidate.ID)) < strings.ToLower(strings.TrimSpace(current.ID))
}

func chatGPTWebAuthUsesFileName(auth *Auth, fileName string) bool {
	if auth == nil || fileName == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(auth.ID), fileName) {
		return true
	}
	return strings.EqualFold(filepath.Base(strings.TrimSpace(auth.FileName)), fileName)
}

func authFilePathQuarantined(auth *Auth, authDir string) bool {
	if auth == nil {
		return false
	}
	path := ""
	if auth.Attributes != nil {
		path = strings.TrimSpace(auth.Attributes["source"])
		if path == "" {
			path = strings.TrimSpace(auth.Attributes["path"])
		}
	}
	if path == "" {
		path = strings.TrimSpace(auth.FileName)
	}
	if path == "" {
		return false
	}
	if !filepath.IsAbs(path) && strings.TrimSpace(authDir) != "" {
		path = filepath.Join(authDir, path)
	}
	return authfileguard.IsQuarantined(path)
}
