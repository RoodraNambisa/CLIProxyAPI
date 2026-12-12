package cliproxy

import (
	"context"
	"strings"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (s *Service) lockAuthModelTransition(authID string) func() {
	unlock, err := s.lockAuthModelTransitionContext(context.Background(), authID)
	if err != nil || unlock == nil {
		return func() {}
	}
	return unlock
}

func (s *Service) lockAuthModelTransitionContext(ctx context.Context, authID string) (func(), error) {
	if s == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return func() {}, nil
	}
	s.authModelTransitionMu.Lock()
	if s.authModelTransitionLocks == nil {
		s.authModelTransitionLocks = make(map[string]*authModelTransitionLockEntry)
	}
	entry := s.authModelTransitionLocks[authID]
	if entry == nil {
		entry = &authModelTransitionLockEntry{semaphore: make(chan struct{}, 1)}
		entry.semaphore <- struct{}{}
		s.authModelTransitionLocks[authID] = entry
	}
	entry.references++
	s.authModelTransitionMu.Unlock()

	select {
	case <-ctx.Done():
		s.releaseAuthModelTransitionReference(authID, entry)
		return nil, ctx.Err()
	case <-entry.semaphore:
	}
	if errContext := ctx.Err(); errContext != nil {
		entry.semaphore <- struct{}{}
		s.releaseAuthModelTransitionReference(authID, entry)
		return nil, errContext
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			entry.semaphore <- struct{}{}
			s.releaseAuthModelTransitionReference(authID, entry)
		})
	}, nil
}

func (s *Service) releaseAuthModelTransitionReference(authID string, entry *authModelTransitionLockEntry) {
	if s == nil || entry == nil {
		return
	}
	s.authModelTransitionMu.Lock()
	defer s.authModelTransitionMu.Unlock()
	entry.references--
	if entry.references == 0 && s.authModelTransitionLocks[authID] == entry {
		delete(s.authModelTransitionLocks, authID)
	}
}

func (s *Service) stopAuthUpdateQueue(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.authQueueMu.Lock()
	cancel := s.authQueueStop
	done := s.authQueueDone
	if cancel != nil {
		cancel()
	}
	s.authQueueMu.Unlock()
	if done == nil {
		return nil
	}
	if s.authQueueWaitObserved != nil {
		s.authQueueWaitObserved()
	}
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.authQueueMu.Lock()
	if s.authQueueDone == done {
		s.authQueueStop = nil
		s.authQueueDone = nil
	}
	s.authQueueMu.Unlock()
	return nil
}

func (s *Service) syncAuthModels(ctx context.Context, authID string) {
	if s == nil || s.coreManager == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	current, ok := s.coreManager.GetByID(authID)
	if !ok || current == nil {
		unlockTransition, errTransition := s.lockAuthModelTransitionContext(ctx, authID)
		if errTransition != nil {
			return
		}
		if replacement, exists := s.coreManager.GetByID(authID); exists && replacement != nil {
			unlockTransition()
			s.enqueueModelSyncTaskForInstallation(
				replacement.ID,
				replacement.RuntimeInstallationID(),
				true,
			)
			return
		}
		s.antigravityModelCapabilities.Delete(authID)
		s.chatGPTWebModelCatalog.Delete(authID)
		GlobalModelRegistry().UnregisterClient(authID)
		unlockTransition()
		return
	}
	if s.modelSyncAuthLoadedObserved != nil {
		s.modelSyncAuthLoadedObserved(current.Clone())
	}
	if isNativeChatGPTWebAuth(current) {
		s.syncChatGPTWebModels(ctx, current)
		return
	}

	lockedCtx, unlockMutation, errMutation := s.coreManager.LockAuthMutation(ctx, current)
	if errMutation != nil {
		return
	}
	if s.modelSyncMutationLockedObserved != nil {
		s.modelSyncMutationLockedObserved(current.Clone())
	}
	unlockTransition, errTransition := s.lockAuthModelTransitionContext(lockedCtx, authID)
	if errTransition != nil {
		unlockMutation()
		return
	}
	current, ok = s.coreManager.CurrentAuthInstallation(current)
	if !ok {
		replacement, exists := s.coreManager.GetByID(authID)
		unlockTransition()
		unlockMutation()
		if exists && replacement != nil {
			s.enqueueModelSyncTaskForInstallation(
				replacement.ID,
				replacement.RuntimeInstallationID(),
				true,
			)
		}
		return
	}
	provider := strings.ToLower(strings.TrimSpace(current.Provider))
	if isNativeChatGPTWebAuth(current) {
		unlockTransition()
		unlockMutation()
		s.syncChatGPTWebModels(ctx, current)
		return
	}
	if provider != "antigravity" || current.Disabled || current.Status == coreauth.StatusDisabled {
		s.antigravityModelCapabilities.Delete(authID)
	}
	s.chatGPTWebModelCatalog.Delete(authID)
	preserveTransientState := provider != "antigravity" &&
		registry.GetGlobalRegistry().GetProviderForClient(current.ID) != "" &&
		authHasTransientState(current)
	if preserveTransientState {
		s.registerModelsForAuthPreservingState(current)
	} else {
		s.registerModelsForAuth(current)
	}
	if preserveTransientState {
		s.coreManager.PruneRegistryModelStatesIfCurrent(lockedCtx, current)
	} else {
		s.coreManager.ReconcileRegistryModelStatesIfCurrent(lockedCtx, current)
	}
	s.coreManager.RefreshSchedulerEntry(current.ID)
	unlockTransition()
	unlockMutation()

	if provider != "antigravity" || current.Disabled || current.Status == coreauth.StatusDisabled {
		return
	}

	hints, source, okFetch := s.fetchAntigravityModelCapabilityHintsWithSource(ctx, current)
	if !okFetch {
		return
	}
	lockedCtx, unlockMutation, errMutation = s.coreManager.LockAuthMutation(ctx, source)
	if errMutation != nil {
		return
	}
	unlockTransition, errTransition = s.lockAuthModelTransitionContext(lockedCtx, authID)
	if errTransition != nil {
		unlockMutation()
		return
	}
	latest, currentSource := s.currentAuthForAntigravityCapability(source)
	if !currentSource {
		unlockTransition()
		unlockMutation()
		return
	}
	entry := &antigravityModelCapabilityCacheEntry{
		RuntimeInstanceID: latest.RuntimeInstanceID(),
		Hints:             hints,
	}
	s.antigravityModelCapabilities.Store(latest.ID, entry)
	s.registerModelsForAuth(latest)
	s.coreManager.ReconcileRegistryModelStatesIfCurrent(lockedCtx, latest)
	s.coreManager.RefreshSchedulerEntry(latest.ID)
	unlockTransition()
	unlockMutation()
}

func (s *Service) currentAuthForAntigravityCapability(source *coreauth.Auth) (*coreauth.Auth, bool) {
	if s == nil || s.coreManager == nil || source == nil || strings.TrimSpace(source.ID) == "" {
		return nil, false
	}
	current, ok := s.coreManager.GetByID(source.ID)
	if !ok || current == nil {
		return nil, false
	}
	if current.Disabled || current.Status == coreauth.StatusDisabled || !strings.EqualFold(strings.TrimSpace(current.Provider), "antigravity") {
		return current, false
	}
	expectedInstanceID := strings.TrimSpace(source.RuntimeInstanceID())
	return current, expectedInstanceID != "" && expectedInstanceID == strings.TrimSpace(current.RuntimeInstanceID())
}

func (s *Service) syncAuthModelsInline(ctx context.Context, authID string) {
	if s == nil {
		return
	}
	s.syncAuthModels(ctx, authID)
}

func (s *Service) syncAuthModelsForGeneration(ctx context.Context, authID string, generation uint64) {
	if s == nil {
		return
	}
	epoch, importOnly, ok := s.beginModelSyncTaskWithKind(authID, generation)
	if !ok {
		return
	}
	if importOnly {
		cfg := s.currentConfig()
		if cfg == nil || !cfg.ChatGPTWeb.Import.Resolved().ValidateModelsAfterUpload {
			s.completeModelSyncTask(authID, epoch, generation, false)
			return
		}
	}
	for attempt := 0; attempt < 2; attempt++ {
		s.syncAuthModels(ctx, authID)
		if !s.completeModelSyncTask(authID, epoch, generation, attempt == 0) {
			return
		}
	}
}

func (s *Service) handleManagementAuthStatusChange(ctx context.Context, auth *coreauth.Auth) {
	if s == nil || auth == nil {
		return
	}
	if strings.TrimSpace(auth.ID) == "" {
		return
	}
	if auth.Disabled || auth.Status == coreauth.StatusDisabled {
		s.antigravityModelCapabilities.Delete(auth.ID)
		if isNativeChatGPTWebAuth(auth) {
			s.chatGPTWebModelCatalog.Delete(auth.ID)
			GlobalModelRegistry().UnregisterClient(auth.ID)
			if s.coreManager != nil {
				s.coreManager.RefreshSchedulerEntry(auth.ID)
			}
		}
		return
	}
	authDir := ""
	if cfg := s.currentConfig(); cfg != nil {
		authDir = strings.TrimSpace(cfg.AuthDir)
	}
	if candidate, ok := s.authMaintenanceCandidateForAuth(auth, authDir, ""); ok {
		s.cancelAuthMaintenanceCandidate(candidate)
	}
	s.ensureExecutorsForAuth(auth)
	if provider := strings.ToLower(strings.TrimSpace(auth.Provider)); provider == "antigravity" || isNativeChatGPTWebAuth(auth) {
		// The manager update hook already queued or completed provider model sync.
		return
	}
	s.syncAuthModels(ctx, auth.ID)
}

func (s *Service) refreshChatGPTWebModelCatalogs(ctx context.Context) {
	if s == nil || s.coreManager == nil {
		return
	}
	for _, auth := range s.coreManager.ChatGPTWebAuths() {
		if !isNativeChatGPTWebAuth(auth) || auth.Disabled || auth.Status == coreauth.StatusDisabled || !auth.LifecycleSelectable() {
			continue
		}
		if !s.enqueueModelSync(auth.ID) {
			s.syncAuthModelsInline(ctx, auth.ID)
		}
	}
}
