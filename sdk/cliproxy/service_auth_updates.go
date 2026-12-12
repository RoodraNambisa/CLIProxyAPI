package cliproxy

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexcookie"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/wsrelay"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (s *Service) ensureAuthUpdateQueue(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.authQueueMu.Lock()
	defer s.authQueueMu.Unlock()
	if s.authUpdates == nil {
		s.authUpdates = make(chan watcher.AuthUpdate, 256)
	}
	if s.authQueueDone != nil {
		select {
		case <-s.authQueueDone:
			s.authQueueStop = nil
			s.authQueueDone = nil
		default:
			return
		}
	}
	queueCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.authQueueStop = cancel
	s.authQueueDone = done
	go func() {
		defer close(done)
		s.consumeAuthUpdates(queueCtx)
	}()
}

func (s *Service) consumeAuthUpdates(ctx context.Context) {
	ctx = coreauth.WithSkipPersist(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case update, ok := <-s.authUpdates:
			if !ok {
				return
			}
			s.handleAuthUpdate(ctx, update)
		labelDrain:
			for {
				select {
				case <-ctx.Done():
					return
				case nextUpdate, okNext := <-s.authUpdates:
					if !okNext {
						return
					}
					s.handleAuthUpdate(ctx, nextUpdate)
				default:
					break labelDrain
				}
			}
		}
	}
}

func (s *Service) emitAuthUpdate(ctx context.Context, update watcher.AuthUpdate) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.watcher != nil {
		result := s.watcher.dispatchRuntimeAuthUpdateResult(update)
		if result.Enqueued || result.Consumed {
			return
		}
		if result.Fallback != nil {
			update = *result.Fallback
		}
	}
	if s.authUpdates != nil {
		select {
		case s.authUpdates <- update:
			return
		default:
			log.Debugf("auth update queue saturated, applying inline action=%v id=%s", update.Action, update.ID)
		}
	}
	s.handleAuthUpdate(ctx, update)
}

func (s *Service) observeAuthUpdateQueued(update watcher.AuthUpdate) {
	if s == nil || s.coreManager == nil {
		return
	}
	switch update.Action {
	case watcher.AuthUpdateActionAdd, watcher.AuthUpdateActionModify, watcher.AuthUpdateActionDelete:
		s.coreManager.MarkChatGPTWebDependencyIndexDirty()
	}
}

func (s *Service) handleAuthUpdate(ctx context.Context, update watcher.AuthUpdate) {
	if s == nil {
		return
	}
	if update.Action == watcher.AuthUpdateActionReconcileChatGPTWebDependencies {
		_, _ = s.reconcileChatGPTWebDependencies(ctx, "watcher")
		return
	}
	if update.Action == watcher.AuthUpdateActionBarrier {
		if update.Applied != nil {
			close(update.Applied)
		}
		return
	}
	s.observeAuthUpdateQueued(update)
	s.cfgMu.RLock()
	cfg := s.cfg
	s.cfgMu.RUnlock()
	if cfg == nil || s.coreManager == nil {
		return
	}
	switch update.Action {
	case watcher.AuthUpdateActionAdd, watcher.AuthUpdateActionModify:
		if update.Auth == nil || update.Auth.ID == "" {
			return
		}
		if !authMaintenancePendingDelete(update.Auth) {
			if candidate, ok := s.authMaintenanceCandidateForAuth(update.Auth, strings.TrimSpace(cfg.AuthDir), ""); ok {
				s.cancelAuthMaintenanceCandidate(candidate)
			}
		}
		s.applyCoreAuthAddOrUpdate(ctx, update.Auth)
	case watcher.AuthUpdateActionDelete:
		id := update.ID
		if id == "" && update.Auth != nil {
			id = update.Auth.ID
		}
		if id == "" {
			return
		}
		deletedPath := authUpdateDeletionPath(update.Auth, strings.TrimSpace(cfg.AuthDir))
		if deletedPath != "" && s.authMaintenancePathStaged(deletedPath) {
			return
		}
		if deletedPath != "" {
			matchesDelete := func(current *coreauth.Auth) bool {
				if current == nil || !sameAuthFilePath(resolveAuthFilePath(current, strings.TrimSpace(cfg.AuthDir)), deletedPath) {
					return false
				}
				if !authDeleteUpdateMatchesCurrentGeneration(update.Auth, current) {
					return false
				}
				return !authUpdateIsMaintenanceDelete(update.Auth) || authMaintenancePendingDelete(current)
			}
			modelSyncEpoch := s.modelSyncTaskEpoch(id)
			current, ok := s.coreManager.GetByID(id)
			if !ok {
				s.cancelModelSyncTaskIfEpoch(id, modelSyncEpoch)
				return
			}
			if !matchesDelete(current) {
				return
			}
			indexes := s.usageAuthIndexesForIDs([]string{id})
			ctx = coreauth.WithSkipPersist(ctx)
			deleted, errDelete := s.coreManager.DeleteIf(ctx, id, matchesDelete)
			if errDelete != nil || !deleted {
				return
			}
			s.cancelModelSyncTaskIfEpoch(id, modelSyncEpoch)
			executorhelps.CloseProxyTransportCachesForAuth(id)
			s.cleanupChatGPTWebModelResourcesAfterDelete(ctx, id, current.RuntimeInstanceID())
			s.removeUsageStatisticsForAuthIndexes(indexes, "auth delete")
			return
		}
		candidate, ok := s.authMaintenanceCandidateForID(id, strings.TrimSpace(cfg.AuthDir), "file_removed")
		if !ok {
			_ = s.deleteCoreAuth(coreauth.WithSkipPersist(ctx), id)
			return
		}
		indexes := s.usageAuthIndexesForIDs(candidate.IDs)
		ctx = coreauth.WithSkipPersist(ctx)
		for _, candidateID := range candidate.IDs {
			if errDelete := s.deleteCoreAuth(ctx, candidateID); errDelete != nil {
				return
			}
		}
		s.removeUsageStatisticsForAuthIndexes(indexes, "auth delete")
	default:
		log.Debugf("received unknown auth update action: %v", update.Action)
	}
}

func (s *Service) reconcileChatGPTWebDependencies(ctx context.Context, reason string) ([]string, error) {
	if s == nil || s.coreManager == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	indexesByID := make(map[string]string)
	modelSyncEpochs := make(map[string]uint64)
	for _, auth := range s.coreManager.List() {
		if auth == nil || !coreauth.ChatGPTWebAuthRetainedForDependents(auth) {
			continue
		}
		indexesByID[auth.ID] = auth.EnsureIndex()
		modelSyncEpochs[auth.ID] = s.modelSyncTaskEpoch(auth.ID)
	}
	deletedIDs, errReconcile := s.coreManager.ReconcileChatGPTWebDependencies(ctx)
	if errReconcile != nil {
		log.WithError(errReconcile).WithField("reason", reason).Warn("failed to reconcile ChatGPT Web credential dependencies")
	}
	if len(deletedIDs) == 0 {
		return nil, errReconcile
	}
	indexes := make([]string, 0, len(deletedIDs))
	for _, id := range deletedIDs {
		s.cancelModelSyncTaskIfEpoch(id, modelSyncEpochs[id])
		executorhelps.CloseProxyTransportCachesForAuth(id)
		s.cleanupChatGPTWebModelResourcesAfterDelete(ctx, id, "")
		if index := strings.TrimSpace(indexesByID[id]); index != "" {
			indexes = append(indexes, index)
		}
	}
	s.removeUsageStatisticsForAuthIndexes(indexes, "chatgpt web dependency reconcile")
	if s.reconcileUsageStatistics("chatgpt web dependency reconcile") > 0 {
		s.persistUsageStatistics("chatgpt-web-dependency-reconcile")
	}
	log.WithFields(log.Fields{"reason": reason, "deleted": len(deletedIDs)}).Info("removed retained Codex credentials without Web dependents")
	return deletedIDs, errReconcile
}

func (s *Service) ensureWebsocketGateway() {
	if s == nil {
		return
	}
	if s.wsGateway != nil {
		return
	}
	opts := wsrelay.Options{
		Path:           "/v1/ws",
		OnConnected:    s.wsOnConnected,
		OnDisconnected: s.wsOnDisconnected,
		LogDebugf:      log.Debugf,
		LogInfof:       log.Infof,
		LogWarnf:       log.Warnf,
	}
	s.wsGateway = wsrelay.NewManager(opts)
}

func (s *Service) wsOnConnected(channelID string) {
	if s == nil || channelID == "" {
		return
	}
	if !strings.HasPrefix(strings.ToLower(channelID), "aistudio-") {
		return
	}
	if s.coreManager != nil {
		if existing, ok := s.coreManager.GetByID(channelID); ok && existing != nil {
			if !existing.Disabled && existing.Status == coreauth.StatusActive {
				return
			}
		}
	}
	now := time.Now().UTC()
	auth := &coreauth.Auth{
		ID:         channelID,  // keep channel identifier as ID
		Provider:   "aistudio", // logical provider for switch routing
		Label:      channelID,  // display original channel id
		Status:     coreauth.StatusActive,
		CreatedAt:  now,
		UpdatedAt:  now,
		Attributes: map[string]string{"runtime_only": "true"},
		Metadata:   map[string]any{"email": channelID}, // metadata drives logging and usage tracking
	}
	log.Infof("websocket provider connected: %s", channelID)
	s.emitAuthUpdate(context.Background(), watcher.AuthUpdate{
		Action: watcher.AuthUpdateActionAdd,
		ID:     auth.ID,
		Auth:   auth,
	})
}

func (s *Service) wsOnDisconnected(channelID string, reason error) {
	if s == nil || channelID == "" {
		return
	}
	if reason != nil {
		if strings.Contains(reason.Error(), "replaced by new connection") {
			log.Infof("websocket provider replaced: %s", channelID)
			return
		}
		log.Warnf("websocket provider disconnected: %s (%v)", channelID, reason)
	} else {
		log.Infof("websocket provider disconnected: %s", channelID)
	}
	ctx := context.Background()
	s.emitAuthUpdate(ctx, watcher.AuthUpdate{
		Action: watcher.AuthUpdateActionDelete,
		ID:     channelID,
	})
}

func (s *Service) applyCoreAuthAddOrUpdate(ctx context.Context, auth *coreauth.Auth) {
	if s == nil || s.coreManager == nil || auth == nil {
		return
	}
	auth = auth.Clone()
	if auth.ID == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.cfgMu.RLock()
	authDir := ""
	if s.cfg != nil {
		authDir = strings.TrimSpace(s.cfg.AuthDir)
	}
	s.cfgMu.RUnlock()
	path := resolveAuthFilePath(auth, authDir)
	lockedCtx, unlockAuthMutation, errMutationLock := s.coreManager.LockAuthMutation(ctx, auth)
	if errMutationLock != nil {
		log.Errorf("failed to lock auth update %s: %v", auth.ID, errMutationLock)
		return
	}
	if s.authUpdateMutationLockedObserved != nil {
		s.authUpdateMutationLockedObserved(auth.Clone())
	}
	mutationLocked := true
	defer func() {
		if mutationLocked {
			unlockAuthMutation()
		}
	}()
	ctx = lockedCtx
	unlockPath := func() {}
	pathLocked := false
	if path != "" {
		var errPathLock error
		unlockPath, errPathLock = authfileguard.LockContext(ctx, path)
		if errPathLock != nil {
			log.Errorf("failed to lock auth file update %s: %v", auth.ID, errPathLock)
			return
		}
		pathLocked = true
		ctx = coreauth.WithSkipPersist(ctx)
	}
	defer func() {
		if pathLocked {
			unlockPath()
		}
	}()
	if !authFileUpdateStillCurrentAtPath(auth, path) {
		log.Debugf("ignoring stale auth file update for %s", auth.ID)
		return
	}
	unlockTransition, errTransition := s.lockAuthModelTransitionContext(ctx, auth.ID)
	if errTransition != nil {
		log.Errorf("failed to lock auth model transition %s: %v", auth.ID, errTransition)
		return
	}
	transitionLocked := true
	defer func() {
		if transitionLocked {
			unlockTransition()
		}
	}()
	s.ensureExecutorsForAuth(auth)

	// IMPORTANT: Update coreManager FIRST, before model registration.
	// This ensures that configuration changes (proxy_url, prefix, etc.) take effect
	// immediately for API calls, rather than waiting for model registration to complete.
	op := "register"
	var err error
	var installed *coreauth.Auth
	existing, existed := s.coreManager.GetByID(auth.ID)
	touchesChatGPTWeb := isNativeChatGPTWebAuth(auth) ||
		(existed && isNativeChatGPTWebAuth(existing))
	managerCtx := context.WithValue(ctx, modelSyncHookSuppressedContextKey{}, true)
	if existed {
		auth.CreatedAt = existing.CreatedAt
		if !existing.Disabled && existing.Status != coreauth.StatusDisabled && !auth.Disabled && auth.Status != coreauth.StatusDisabled {
			auth.LastRefreshedAt = existing.LastRefreshedAt
			auth.NextRefreshAfter = existing.NextRefreshAfter
			if !touchesChatGPTWeb && len(auth.ModelStates) == 0 && len(existing.ModelStates) > 0 {
				auth.ModelStates = existing.ModelStates
			}
		}
		preserveChatGPTWebReplacementRuntimeState(existing, auth)
		op = "update"
		installed, err = s.coreManager.Update(managerCtx, auth)
	} else {
		installed, err = s.coreManager.Register(managerCtx, auth)
	}
	if pathLocked {
		unlockPath()
		pathLocked = false
	}
	unlockAuthMutation()
	mutationLocked = false
	if err != nil {
		log.Errorf("failed to %s auth %s: %v", op, auth.ID, err)
		current, ok := s.coreManager.GetByID(auth.ID)
		if !ok || current.Disabled {
			GlobalModelRegistry().UnregisterClient(auth.ID)
			return
		}
		auth = current
	} else {
		auth = installed
		executorhelps.CloseProxyTransportCachesForAuth(auth.ID)
	}
	registryAction := chatGPTWebRegistryStateNone
	currentInstallation := false
	if touchesChatGPTWeb {
		var current *coreauth.Auth
		current, currentInstallation = s.coreManager.CurrentAuthInstallation(auth)
		if currentInstallation {
			auth = current
			registryAction = s.reconcileChatGPTWebAuthStateLocked(ctx, auth, true, false)
		}
	}
	unlockTransition()
	transitionLocked = false
	if currentInstallation {
		s.applyChatGPTWebRegistryState(ctx, auth, registryAction)
	}

	// Register models after auth is updated in coreManager.
	// When the background model sync pool is running, keep this work off the
	// auth update hot path so watcher bursts do not block on registry sync.
	if !s.enqueueModelSync(auth.ID) {
		s.syncAuthModelsInline(ctx, auth.ID)
	}
	if isNativeChatGPTWebAuth(auth) {
		s.triggerChatGPTWebRelogin(auth)
	}
}

func authFileUpdateStillCurrent(auth *coreauth.Auth, authDir string) bool {
	path := resolveAuthFilePath(auth, authDir)
	return authFileUpdateStillCurrentAtPath(auth, path)
}

func authFileUpdateStillCurrentAtPath(auth *coreauth.Auth, path string) bool {
	if path == "" {
		return true
	}
	data, errRead := sdkAuth.ReadAuthFileSnapshot(path)
	if errRead != nil || len(data) == 0 || coreauth.IsRetiredGeminiCLIAuthFileData(data) {
		return false
	}
	expectedHash := ""
	if auth.Attributes != nil {
		expectedHash = strings.TrimSpace(auth.Attributes[coreauth.SourceHashAttributeKey])
	}
	if expectedHash == "" {
		return true
	}
	current := &coreauth.Auth{}
	if errSync := coreauth.SyncPersistedMetadataAndSourceHash(current, data); errSync != nil || current.Attributes == nil {
		return false
	}
	return strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey]) == expectedHash
}

func (s *Service) applyCoreAuthRemoval(ctx context.Context, id string) {
	s.applyCoreAuthRemovalWithReason(ctx, id, "", false)
}

func (s *Service) deleteCoreAuth(ctx context.Context, id string) error {
	if s == nil || s.coreManager == nil {
		return nil
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	removedRuntimeInstanceID := ""
	modelSyncEpoch := s.modelSyncTaskEpoch(id)
	if current, ok := s.coreManager.GetByID(id); ok && current != nil {
		removedRuntimeInstanceID = current.RuntimeInstanceID()
	}
	errDelete := s.coreManager.Delete(ctx, id)
	_, stillInstalled := s.coreManager.GetByID(id)
	if errDelete != nil && stillInstalled {
		log.Errorf("failed to delete auth %s: %v", id, errDelete)
		return errDelete
	}
	codexcookie.Default.Forget(id)
	s.cancelModelSyncTaskIfEpoch(id, modelSyncEpoch)
	executorhelps.CloseProxyTransportCachesForAuth(id)
	s.antigravityModelCapabilities.Delete(id)
	s.cleanupChatGPTWebModelResourcesAfterDelete(ctx, id, removedRuntimeInstanceID)
	if errDelete != nil {
		log.WithError(errDelete).Warnf("auth %s was quarantined after an uncertain persistent deletion", id)
	}
	return errDelete
}

func (s *Service) applyCoreAuthRemovalWithReason(ctx context.Context, id string, reason string, pendingDelete bool) bool {
	if s == nil || strings.TrimSpace(id) == "" {
		return false
	}
	if s.coreManager == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	id = strings.TrimSpace(id)
	existing, ok := s.coreManager.GetByID(id)
	if !ok || existing == nil {
		executorhelps.CloseProxyTransportCachesForAuth(id)
		s.antigravityModelCapabilities.Delete(id)
		s.cleanupChatGPTWebModelResourcesAfterDelete(ctx, id, "")
		return true
	}

	now := time.Now().UTC()
	previousDisabled := existing.Disabled
	existing.Disabled = true
	existing.Unavailable = true
	existing.Status = coreauth.StatusDisabled
	if pendingDelete {
		if strings.TrimSpace(reason) == "" {
			reason = "pending_delete"
		}
		existing.StatusMessage = fmt.Sprintf("disabled by auth maintenance (%s)", reason)
	} else if strings.TrimSpace(reason) != "" {
		existing.StatusMessage = fmt.Sprintf("disabled by auth maintenance (%s)", reason)
	} else if existing.StatusMessage == "" {
		existing.StatusMessage = "disabled"
	}
	existing.UpdatedAt = now
	if existing.Metadata == nil {
		existing.Metadata = make(map[string]any)
	}
	existing.Metadata["disabled"] = true
	if pendingDelete {
		if _, exists := existing.Metadata[authMaintenancePreviousDisabledKey]; !exists {
			existing.Metadata[authMaintenancePreviousDisabledKey] = previousDisabled
		}
		existing.Metadata[authMaintenanceActionMetadataKey] = authMaintenanceDeleteAction
		existing.Metadata[authMaintenancePendingDeleteMetadataKey] = true
	} else {
		delete(existing.Metadata, authMaintenancePendingDeleteMetadataKey)
	}
	if strings.TrimSpace(reason) != "" {
		if !pendingDelete {
			existing.Metadata[authMaintenanceActionMetadataKey] = authMaintenanceDisableAction
		}
		existing.Metadata[authMaintenanceReasonMetadataKey] = strings.TrimSpace(reason)
		existing.Metadata[authMaintenanceMarkedAtMetadataKey] = now.Format(time.RFC3339Nano)
	} else {
		if pendingDelete {
			existing.Metadata[authMaintenanceMarkedAtMetadataKey] = now.Format(time.RFC3339Nano)
		} else {
			delete(existing.Metadata, authMaintenanceActionMetadataKey)
			delete(existing.Metadata, authMaintenanceMarkedAtMetadataKey)
		}
		delete(existing.Metadata, authMaintenanceReasonMetadataKey)
	}

	if _, err := s.coreManager.Update(ctx, existing); err != nil {
		log.Errorf("failed to disable auth %s: %v", id, err)
		return false
	}
	executorhelps.CloseProxyTransportCachesForAuth(id)
	s.antigravityModelCapabilities.Delete(id)
	s.chatGPTWebModelCatalog.Delete(id)
	GlobalModelRegistry().UnregisterClient(id)
	if strings.EqualFold(strings.TrimSpace(existing.Provider), "codex") {
		s.ensureExecutorsForAuth(existing)
	}
	return true
}
