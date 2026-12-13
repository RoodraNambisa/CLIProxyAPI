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
	if errLock := m.chatGPTWebDependencyMutation.lock(ctx); errLock != nil {
		return report, errLock
	}
	dependencyLocked := true
	defer func() {
		if dependencyLocked {
			m.chatGPTWebDependencyMutation.unlock()
		}
	}()
	unlockBarrier, errBarrier := m.lockPersistBarrierWrite(ctx)
	if errBarrier != nil {
		return report, errBarrier
	}
	defer unlockBarrier()
	m.mu.RLock()
	store := m.store
	storeRevision := m.storeRevision
	previous := make(map[string]loadAuthInstanceSummary, len(m.auths))
	for id, auth := range m.auths {
		previous[id] = snapshotLoadAuthInstance(auth)
	}
	m.mu.RUnlock()
	if store == nil {
		return report, nil
	}
	var items []*Auth
	var err error
	if reportingStore, ok := store.(LoadReportingStore); ok {
		items, report, err = reportingStore.ListWithReport(ctx)
	} else {
		items, err = store.List(ctx)
		report.Scanned = int64(len(items))
		report.Loaded = int64(len(items))
	}
	if err != nil {
		return report, err
	}
	items = deduplicateLoadedChatGPTWebAuths(items)
	loaded := make(map[string]*Auth, len(items))
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		cfg = &internalconfig.Config{}
	}
	for _, auth := range items {
		if auth == nil || auth.ID == "" {
			continue
		}
		if IsRetiredGeminiCLIAuth(auth) {
			WarnRetiredGeminiCLIAuthIgnored()
			continue
		}
		if authFilePathQuarantined(auth, cfg.AuthDir) {
			continue
		}
		auth.EnsureIndex()
		// SDK stores can return a clone from a different manager. Reconcile
		// Codex observations only with this manager's live instance below.
		var loadedAuth *Auth
		if strings.EqualFold(auth.Provider, "codex") {
			loadedAuth = auth.CloneWithoutRuntimeInstance()
		} else {
			loadedAuth = auth.Clone()
		}
		normalizeModelStates(loadedAuth)
		if errRules := prepareAuthSettings(loadedAuth); errRules != nil {
			log.WithError(errRules).Warn("auth: skipping credential with invalid local settings")
			continue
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
				continue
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
			loadedAuth.instanceState = &authInstanceState{}
		}
		loaded[auth.ID] = loadedAuth
	}
	if m.FillOrderSupported() {
		inputs := make([]fillorder.Input, 0, len(loaded))
		for _, a := range loaded {
			inputs = append(inputs, m.fillOrderInput(a))
		}
		if errOrder := m.fillOrder.Reconcile(inputs); errOrder != nil {
			return report, errOrder
		}
		for id, a := range loaded {
			if r, ok := m.fillOrder.Lookup(id); ok {
				a.fillOrderRecord = &r
			}
		}
	}
	schedulerAuths := make([]*Auth, 0, len(loaded))
	for _, auth := range loaded {
		schedulerAuths = append(schedulerAuths, auth.Clone())
	}
	sort.Slice(schedulerAuths, func(i, j int) bool {
		return schedulerAuths[i].ID < schedulerAuths[j].ID
	})

	var (
		removed  map[string]*Auth
		replaced map[string]*Auth
	)
	for {
		cfg = m.currentConfig()
		indexState := buildManagerAuthIndexState(loaded, items, true, cfg)
		modelRouting := buildAPIKeyModelRoutingSnapshot(loaded, cfg)

		m.mu.Lock()
		if m.storeRevision != storeRevision {
			m.mu.Unlock()
			return report, errors.New("auth store changed during load")
		}
		if m.currentConfig() != cfg {
			m.mu.Unlock()
			continue
		}
		removed = make(map[string]*Auth)
		replaced = make(map[string]*Auth)
		for id, auth := range m.auths {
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
		for _, loadedAuth := range loaded {
			if loadedAuth != nil && loadedAuth.instanceState != nil {
				loadedAuth.bindExecutorOwner(m.executors[executorKeyFromAuth(loadedAuth)])
			}
		}
		m.auths = loaded
		m.applyManagerAuthIndexStateLocked(indexState)
		m.apiKeyModelRouting.Store(modelRouting)
		m.mu.Unlock()
		break
	}

	m.syncSchedulerFromSnapshot(schedulerAuths)
	for id := range removed {
		m.syncCooldownStatus(id)
		m.cleanupRemovedAuthRuntimeStateAfterQuarantine(id)
	}
	unlockBarrier()
	m.chatGPTWebDependencyMutation.unlock()
	dependencyLocked = false
	for id, auth := range removed {
		m.finishAuthSessionCleanup(id, auth, "auth_reloaded", nil)
	}
	for id, auth := range replaced {
		m.finishAuthSessionCleanup(id, auth, "auth_replaced", nil)
	}
	report.Loaded = int64(len(loaded))
	if report.Scanned < report.Loaded {
		report.Scanned = report.Loaded
	}
	report.Skipped = report.Scanned - report.Loaded
	return report, nil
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
