package cliproxy

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (s *Service) wakeAuthMaintenance() {
	if s == nil {
		return
	}
	s.ensureAuthMaintenanceQueue()
	select {
	case s.maintenanceWake <- struct{}{}:
	default:
	}
}

func (s *Service) markAuthMaintenanceChange(authID string) {
	if s == nil {
		return
	}
	cfg := s.currentConfig()
	if cfg == nil || (!cfg.AuthMaintenance.Enable && !cfg.ChatGPTWeb.AutoDeleteDeadAuths) {
		return
	}
	s.markAuthMaintenanceDirty(authID)
}

func (s *Service) markAuthMaintenanceDirty(authID string) bool {
	if s == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false
	}
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()
	if _, exists := s.maintenanceDirtySet[authID]; exists {
		s.maintenanceMu.Unlock()
		return false
	}
	if len(s.maintenanceDirtyQueue) >= authMaintenanceDirtyQueueLimit {
		s.maintenanceRescanNeeded = true
		s.maintenanceBackpressure++
		s.maintenanceMu.Unlock()
		s.wakeAuthMaintenance()
		return false
	}
	s.maintenanceDirtySet[authID] = struct{}{}
	s.maintenanceDirtyQueue = append(s.maintenanceDirtyQueue, authID)
	s.maintenanceMu.Unlock()
	s.wakeAuthMaintenance()
	return true
}

func (s *Service) takeAuthMaintenanceDirtyIDs(limit int) []string {
	if s == nil || limit <= 0 {
		return nil
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if len(s.maintenanceDirtyQueue) == 0 {
		return nil
	}
	if limit > len(s.maintenanceDirtyQueue) {
		limit = len(s.maintenanceDirtyQueue)
	}
	ids := append([]string(nil), s.maintenanceDirtyQueue[:limit]...)
	clear(s.maintenanceDirtyQueue[:limit])
	s.maintenanceDirtyQueue = s.maintenanceDirtyQueue[limit:]
	if len(s.maintenanceDirtyQueue) == 0 {
		s.maintenanceDirtyQueue = nil
	}
	for _, id := range ids {
		delete(s.maintenanceDirtySet, id)
	}
	return ids
}

func (s *Service) hasAuthMaintenanceDirtyIDs() bool {
	if s == nil {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	return len(s.maintenanceDirtyQueue) > 0
}

func (s *Service) installAuthMaintenanceHook(ctx context.Context) int64 {
	if s == nil || s.coreManager == nil {
		return 0
	}
	hook := authMaintenanceHook{service: s}
	s.coreManager.AddHook(hook)
	// The store is loaded before this hook is installed. Bootstrap every
	// preloaded auth so providers whose watcher snapshot is seeded from the
	// store still receive their initial executor and model registration.
	ids := s.coreManager.AuthIDs()
	if len(ids) == 0 {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	jobs := make(chan string, authMaintenanceBootstrapQueueSize)
	var workers sync.WaitGroup
	var processed atomic.Int64
	for range min(authMaintenanceBootstrapWorkers, len(ids)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for id := range jobs {
				auth, ok := s.coreManager.GetByID(id)
				if !ok {
					continue
				}
				s.ensureExecutorsForAuth(auth)
				hook.OnAuthUpdated(ctx, auth)
				processed.Add(1)
			}
		}()
	}
	for _, id := range ids {
		select {
		case <-ctx.Done():
			close(jobs)
			workers.Wait()
			return processed.Load()
		case jobs <- id:
		}
	}
	close(jobs)
	workers.Wait()
	s.reconcileChatGPTWebUnauthorizedRecovery()
	return processed.Load()
}

func (s *Service) triggerChatGPTWebRelogin(auth *coreauth.Auth) {
	if s == nil || s.coreManager == nil || auth == nil || auth.Disabled || !strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") {
		return
	}
	state := auth.LifecycleState()
	if state != coreauth.LifecycleStateReloginPending && state != coreauth.LifecycleStateReauthRequired {
		return
	}
	if _, _, isCompat := openAICompatInfoFromAuth(auth); isCompat {
		return
	}
	if s.chatGPTWebReloginObserved != nil {
		s.chatGPTWebReloginObserved(auth)
	}
	s.ensureExecutorsForAuth(auth)
	registered, ok := s.coreManager.Executor("chatgpt-web")
	if !ok {
		return
	}
	chatGPTWebExecutor, ok := registered.(*executor.ChatGPTWebExecutor)
	if !ok {
		return
	}
	if state == coreauth.LifecycleStateReauthRequired {
		chatGPTWebExecutor.SyncUnauthorizedRecovery(auth)
		return
	}
	chatGPTWebExecutor.TriggerBackgroundRelogin(auth)
}

func (s *Service) reconcileChatGPTWebUnauthorizedRecovery() {
	if s == nil || s.coreManager == nil {
		return
	}
	registered, ok := s.coreManager.Executor(chatgptwebauth.Provider)
	if !ok {
		return
	}
	chatGPTWebExecutor, ok := registered.(*executor.ChatGPTWebExecutor)
	if !ok {
		return
	}
	chatGPTWebExecutor.ScheduleUnauthorizedRecoveryReconcile()
}

func (s *Service) syncChatGPTWebAccountInfoRecovery(auth *coreauth.Auth) {
	if s == nil || s.coreManager == nil || auth == nil {
		return
	}
	registered, ok := s.coreManager.Executor(chatgptwebauth.Provider)
	if !ok {
		return
	}
	chatGPTWebExecutor, ok := registered.(*executor.ChatGPTWebExecutor)
	if !ok {
		return
	}
	chatGPTWebExecutor.SyncAccountInfoRecovery(auth)
}

func (s *Service) enqueueAuthMaintenanceCandidate(candidate authMaintenanceCandidate) bool {
	if s == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" || len(candidate.IDs) == 0 {
		return false
	}
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if _, exists := s.maintenancePending[key]; exists {
		return false
	}
	if len(s.maintenanceQueue) >= authMaintenanceQueueLimit {
		s.maintenanceRescanNeeded = true
		s.maintenanceBackpressure++
		return false
	}
	candidate.Generation = s.maintenanceGeneration[key]
	s.maintenancePending[key] = struct{}{}
	s.maintenanceQueue = append(s.maintenanceQueue, candidate)
	return true
}

func (s *Service) dequeueAuthMaintenanceCandidate() (authMaintenanceCandidate, bool) {
	if s == nil {
		return authMaintenanceCandidate{}, false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if len(s.maintenanceQueue) == 0 {
		return authMaintenanceCandidate{}, false
	}
	candidate := s.maintenanceQueue[0]
	s.maintenanceQueue[0] = authMaintenanceCandidate{}
	s.maintenanceQueue = s.maintenanceQueue[1:]
	if len(s.maintenanceQueue) == 0 {
		s.maintenanceQueue = nil
	}
	delete(s.maintenancePending, strings.TrimSpace(candidate.Key))
	return candidate, true
}

func (s *Service) consumeAuthMaintenanceRescanNeeded() bool {
	if s == nil {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if !s.maintenanceRescanNeeded || len(s.maintenanceQueue) > authMaintenanceQueueLimit/2 || len(s.maintenanceDirtyQueue) > authMaintenanceDirtyQueueLimit/2 {
		return false
	}
	s.maintenanceRescanNeeded = false
	return true
}

func authMaintenanceCandidateEnabled(candidate authMaintenanceCandidate, genericEnabled, webDeadEnabled bool) bool {
	if genericEnabled {
		return true
	}
	return webDeadEnabled && isChatGPTWebDeadMaintenanceCandidate(candidate)
}

func isChatGPTWebDeadMaintenanceCandidate(candidate authMaintenanceCandidate) bool {
	return strings.HasPrefix(strings.TrimSpace(candidate.Reason), "chatgpt_web_dead_")
}

func (s *Service) dequeueProcessableAuthMaintenanceCandidate(genericEnabled bool) (authMaintenanceCandidate, bool) {
	if s == nil {
		return authMaintenanceCandidate{}, false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	now := time.Now()
	selected := -1
	for index, candidate := range s.maintenanceQueue {
		if !candidate.NextAttemptAt.IsZero() && now.Before(candidate.NextAttemptAt) {
			continue
		}
		if isChatGPTWebDeadMaintenanceCandidate(candidate) {
			selected = index
			break
		}
		if genericEnabled && selected < 0 {
			selected = index
		}
	}
	if selected < 0 {
		return authMaintenanceCandidate{}, false
	}
	candidate := s.maintenanceQueue[selected]
	s.maintenanceQueue = append(s.maintenanceQueue[:selected], s.maintenanceQueue[selected+1:]...)
	delete(s.maintenancePending, strings.TrimSpace(candidate.Key))
	return candidate, true
}

func (s *Service) nextAuthMaintenanceRetryDelay(genericEnabled, webDeadEnabled bool, now time.Time) (time.Duration, bool) {
	if s == nil {
		return 0, false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	var earliest time.Time
	for _, candidate := range s.maintenanceQueue {
		if !authMaintenanceCandidateEnabled(candidate, genericEnabled, webDeadEnabled) || candidate.NextAttemptAt.IsZero() || !now.Before(candidate.NextAttemptAt) {
			continue
		}
		if earliest.IsZero() || candidate.NextAttemptAt.Before(earliest) {
			earliest = candidate.NextAttemptAt
		}
	}
	if earliest.IsZero() {
		return 0, false
	}
	return earliest.Sub(now), true
}

func authMaintenanceDeleteRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	index := attempt - 1
	if index >= len(authMaintenanceDeleteRetryDelays) {
		index = len(authMaintenanceDeleteRetryDelays) - 1
	}
	return authMaintenanceDeleteRetryDelays[index]
}

func (s *Service) requeueAuthMaintenanceCandidate(candidate authMaintenanceCandidate) bool {
	candidate.Attempts++
	candidate.NextAttemptAt = time.Now().Add(authMaintenanceDeleteRetryDelay(candidate.Attempts))
	return s.enqueueAuthMaintenanceCandidate(candidate)
}

func (s *Service) setAuthMaintenanceDependencyReconcilePending(pending bool) {
	if s == nil {
		return
	}
	s.maintenanceMu.Lock()
	s.maintenanceDependencyReconcilePending = pending
	s.maintenanceMu.Unlock()
	if pending {
		s.wakeAuthMaintenance()
	}
}

func (s *Service) authMaintenanceDependencyReconcileRequired() bool {
	if s == nil {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	return s.maintenanceDependencyReconcilePending
}

func (s *Service) hasQueuedAuthMaintenanceCandidates() bool {
	if s == nil {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	return len(s.maintenanceQueue) > 0
}

func (s *Service) hasEnabledAuthMaintenanceCandidates(genericEnabled, webDeadEnabled bool) bool {
	if s == nil {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	for _, candidate := range s.maintenanceQueue {
		if authMaintenanceCandidateEnabled(candidate, genericEnabled, webDeadEnabled) {
			return true
		}
	}
	return false
}

func (s *Service) hasReadyAuthMaintenanceCandidates(genericEnabled, webDeadEnabled bool, now time.Time) bool {
	if s == nil {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	for _, candidate := range s.maintenanceQueue {
		if !authMaintenanceCandidateEnabled(candidate, genericEnabled, webDeadEnabled) {
			continue
		}
		if candidate.NextAttemptAt.IsZero() || !now.Before(candidate.NextAttemptAt) {
			return true
		}
	}
	return false
}

func (s *Service) runAuthMaintenanceCheckpoint(ctx context.Context, reason string) {
	if s == nil {
		return
	}
	if _, errReconcile := s.reconcileChatGPTWebDependencies(ctx, reason); errReconcile != nil {
		s.setAuthMaintenanceDependencyReconcilePending(true)
	} else {
		s.setAuthMaintenanceDependencyReconcilePending(false)
	}
	if s.reconcileUsageStatistics(reason) > 0 {
		s.persistUsageStatistics("auth-maintenance-checkpoint")
	}
}

func (s *Service) authMaintenanceCandidateQueued(candidate authMaintenanceCandidate) bool {
	if s == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" {
		return false
	}
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	_, exists := s.maintenancePending[key]
	return exists
}

func (s *Service) authMaintenanceCandidateQueuedForEnabledPolicy(candidate authMaintenanceCandidate, genericEnabled, webDeadEnabled bool) bool {
	if s == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" {
		return false
	}
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	for index, queued := range s.maintenanceQueue {
		if strings.TrimSpace(queued.Key) != key {
			continue
		}
		if isChatGPTWebDeadMaintenanceCandidate(candidate) && !isChatGPTWebDeadMaintenanceCandidate(queued) {
			s.maintenanceQueue = append(s.maintenanceQueue[:index], s.maintenanceQueue[index+1:]...)
			delete(s.maintenancePending, key)
			s.maintenanceGeneration[key]++
			return false
		}
		if authMaintenanceCandidateEnabled(queued, genericEnabled, webDeadEnabled) {
			return true
		}
		s.maintenanceQueue = append(s.maintenanceQueue[:index], s.maintenanceQueue[index+1:]...)
		delete(s.maintenancePending, key)
		s.maintenanceGeneration[key]++
		return false
	}
	_, exists := s.maintenancePending[key]
	if !exists && isChatGPTWebDeadMaintenanceCandidate(candidate) {
		s.maintenanceGeneration[key]++
	}
	return exists
}

func (s *Service) cancelAuthMaintenanceCandidate(candidate authMaintenanceCandidate) bool {
	return s.cancelAuthMaintenanceKey(strings.TrimSpace(candidate.Key))
}

func (s *Service) cancelAuthMaintenanceKey(key string) bool {
	if s == nil {
		return false
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return false
	}
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()

	removed := false
	var canceled authMaintenanceCandidate
	queued := false
	filtered := s.maintenanceQueue[:0]
	for _, candidate := range s.maintenanceQueue {
		if strings.TrimSpace(candidate.Key) == key {
			removed = true
			canceled = candidate
			queued = true
			continue
		}
		filtered = append(filtered, candidate)
	}
	s.maintenanceQueue = filtered
	if _, exists := s.maintenancePending[key]; exists {
		delete(s.maintenancePending, key)
		removed = true
	}
	s.maintenanceGeneration[key]++
	generation := s.maintenanceDeleteGenerations[key]
	if generation != nil && queued {
		delete(s.maintenanceDeleteGenerations, key)
		s.maintenanceDeleteClearing[key] = generation
	}
	s.maintenanceMu.Unlock()
	// A queued retry is not mutating persistence, so its quarantine can be
	// cleared immediately. An in-flight delete owns its generation until it
	// observes cancellation or finishes, preventing a crash-recovery gap.
	if generation != nil && queued {
		canceled.Key = key
		errClear := s.clearAuthMaintenanceDeleteQuarantine(canceled, generation)
		s.maintenanceMu.Lock()
		if s.maintenanceDeleteClearing[key] == generation {
			delete(s.maintenanceDeleteClearing, key)
			if errClear != nil && s.maintenanceDeleteGenerations[key] == nil {
				s.maintenanceDeleteGenerations[key] = generation
			}
		}
		s.maintenanceMu.Unlock()
		s.wakeAuthMaintenance()
		if errClear != nil {
			log.WithError(errClear).Warnf("failed to clear canceled auth maintenance quarantine for %s", canceled.Path)
		}
	}
	return removed
}

func (s *Service) authMaintenanceCandidateCanceled(candidate authMaintenanceCandidate) bool {
	if s == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	return s.maintenanceGeneration[key] != candidate.Generation
}

func (s *Service) authMaintenanceDeleteGeneration(candidate authMaintenanceCandidate, expectedHash string) (*authfileguard.DeleteGeneration, bool, error) {
	if s == nil {
		return nil, false, errors.New("auth maintenance service is unavailable")
	}
	key := strings.TrimSpace(candidate.Key)
	expectedHash = strings.TrimSpace(expectedHash)
	if key == "" || expectedHash == "" {
		return nil, false, errors.New("auth maintenance deletion identity is incomplete")
	}
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if s.maintenanceDeleteClearing[key] != nil {
		return nil, false, authfileguard.ErrDeleteGenerationUncertain
	}
	if generation := s.maintenanceDeleteGenerations[key]; generation != nil {
		if generation.ExpectedHash() != expectedHash {
			return nil, false, authfileguard.ErrPersistGenerationStale
		}
		return generation, false, nil
	}
	generation := authfileguard.NewDeleteGeneration(expectedHash)
	s.maintenanceDeleteGenerations[key] = generation
	return generation, true, nil
}

func (s *Service) forgetAuthMaintenanceDeleteGeneration(candidate authMaintenanceCandidate, generation *authfileguard.DeleteGeneration) {
	if s == nil || generation == nil {
		return
	}
	key := strings.TrimSpace(candidate.Key)
	s.maintenanceMu.Lock()
	if s.maintenanceDeleteGenerations[key] == generation {
		delete(s.maintenanceDeleteGenerations, key)
	}
	s.maintenanceMu.Unlock()
}

func (s *Service) clearAuthMaintenanceDeleteQuarantine(candidate authMaintenanceCandidate, generation *authfileguard.DeleteGeneration) error {
	if s == nil || generation == nil || strings.TrimSpace(candidate.Path) == "" {
		return nil
	}
	authDir := ""
	if cfg := s.currentConfig(); cfg != nil {
		authDir = strings.TrimSpace(cfg.AuthDir)
	}
	if errClear := watcher.ClearAuthDeleteQuarantine(s.configPath, authDir, candidate.Path, generation); errClear != nil {
		return errClear
	}
	s.forgetAuthMaintenanceDeleteGeneration(candidate, generation)
	return nil
}

func authMaintenanceExpectedSourceHash(contents []byte) string {
	if hash, errHash := coreauth.CanonicalSourceHashFromBytes(contents); errHash == nil && strings.TrimSpace(hash) != "" {
		return hash
	}
	return coreauth.SourceHashFromBytes(contents)
}

func (s *Service) markAuthMaintenanceStagedPath(path string) {
	if s == nil {
		return
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return
	}
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()
	s.maintenanceStaged[path]++
	s.maintenanceMu.Unlock()
}

func (s *Service) unmarkAuthMaintenanceStagedPath(path string) {
	if s == nil {
		return
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if count, ok := s.maintenanceStaged[path]; ok {
		if count <= 1 {
			delete(s.maintenanceStaged, path)
			return
		}
		s.maintenanceStaged[path] = count - 1
	}
}

func (s *Service) releaseAuthMaintenanceStagedPath(path string) {
	if s == nil {
		return
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return
	}
	time.AfterFunc(authMaintenanceStagedIgnoreWindow, func() {
		s.unmarkAuthMaintenanceStagedPath(path)
	})
}

func (s *Service) authMaintenancePathStaged(path string) bool {
	if s == nil {
		return false
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return false
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	return s.maintenanceStaged[path] > 0
}

func authMaintenancePathsEqual(first, second string) bool {
	first = authfileguard.PathIdentity(first)
	second = authfileguard.PathIdentity(second)
	return first != "" && first == second
}
