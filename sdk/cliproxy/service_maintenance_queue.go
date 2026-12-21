package cliproxy

import (
	"context"
	"errors"
	"slices"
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

func (q *maintenanceQueue) notify() {
	if q == nil {
		return
	}
	q.ensure()
	select {
	case q.wake <- struct{}{}:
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
	s.maintenance.markDirty(authID)
}

func (q *maintenanceQueue) markDirty(authID string) bool {
	if q == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false
	}
	q.ensure()
	q.mu.Lock()
	if _, exists := q.dirtySet[authID]; exists {
		q.mu.Unlock()
		return false
	}
	if len(q.dirtyQueue) >= authMaintenanceDirtyQueueLimit {
		q.rescanNeeded = true
		q.backpressure++
		q.mu.Unlock()
		q.notify()
		return false
	}
	q.dirtySet[authID] = struct{}{}
	q.dirtyQueue = append(q.dirtyQueue, authID)
	q.mu.Unlock()
	q.notify()
	return true
}

func (q *maintenanceQueue) takeDirtyIDs(limit int) []string {
	if q == nil || limit <= 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.dirtyQueue) == 0 {
		return nil
	}
	if limit > len(q.dirtyQueue) {
		limit = len(q.dirtyQueue)
	}
	ids := append([]string(nil), q.dirtyQueue[:limit]...)
	clear(q.dirtyQueue[:limit])
	q.dirtyQueue = q.dirtyQueue[limit:]
	if len(q.dirtyQueue) == 0 {
		q.dirtyQueue = nil
	}
	for _, id := range ids {
		delete(q.dirtySet, id)
	}
	return ids
}

func (q *maintenanceQueue) hasDirtyIDs() bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.dirtyQueue) > 0
}

func (s *Service) installAuthMaintenanceHook(ctx context.Context) int64 {
	if s == nil || s.coreManager == nil {
		return 0
	}
	hook := authMaintenanceHook{service: s}
	if !s.lifetime.attachMaintenance(func() func() { return s.coreManager.SubscribeHook(hook) }) {
		return 0
	}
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

func (q *maintenanceQueue) enqueueCandidate(candidate authMaintenanceCandidate) bool {
	if q == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" || len(candidate.IDs) == 0 {
		return false
	}
	q.ensure()
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, exists := q.pending[key]; exists {
		return false
	}
	// Validate retries under the same lock as admission. A cancellation
	// between the last I/O failure and the retry must remain effective.
	if candidate.Generation != 0 && q.canceledLocked(key, candidate.Generation) {
		return false
	}
	if len(q.queue) >= authMaintenanceQueueLimit {
		q.rescanNeeded = true
		q.backpressure++
		return false
	}
	candidate.Generation = 0
	q.pending[key] = struct{}{}
	q.queue = append(q.queue, candidate)
	return true
}

func (q *maintenanceQueue) dequeueCandidate() (authMaintenanceCandidate, bool) {
	if q == nil {
		return authMaintenanceCandidate{}, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.queue) == 0 {
		return authMaintenanceCandidate{}, false
	}
	candidate := q.queue[0]
	q.queue[0] = authMaintenanceCandidate{}
	q.queue = q.queue[1:]
	if len(q.queue) == 0 {
		q.queue = nil
	}
	delete(q.pending, strings.TrimSpace(candidate.Key))
	return q.beginLocked(candidate), true
}

func (q *maintenanceQueue) consumeRescanNeeded() bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.rescanNeeded || len(q.queue) > authMaintenanceQueueLimit/2 || len(q.dirtyQueue) > authMaintenanceDirtyQueueLimit/2 {
		return false
	}
	q.rescanNeeded = false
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

func (q *maintenanceQueue) dequeueProcessableCandidate(genericEnabled bool) (authMaintenanceCandidate, bool) {
	if q == nil {
		return authMaintenanceCandidate{}, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	selected := -1
	for index, candidate := range q.queue {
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
	candidate := q.queue[selected]
	q.queue = slices.Delete(q.queue, selected, selected+1)
	delete(q.pending, strings.TrimSpace(candidate.Key))
	return q.beginLocked(candidate), true
}

func (q *maintenanceQueue) nextRetryDelay(genericEnabled, webDeadEnabled bool, now time.Time) (time.Duration, bool) {
	if q == nil {
		return 0, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	var earliest time.Time
	for _, candidate := range q.queue {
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

func (q *maintenanceQueue) requeueCandidate(candidate authMaintenanceCandidate) bool {
	if candidate.Generation == 0 {
		return false
	}
	candidate.Attempts++
	candidate.NextAttemptAt = time.Now().Add(authMaintenanceDeleteRetryDelay(candidate.Attempts))
	return q.enqueueCandidate(candidate)
}

func (q *maintenanceQueue) setDependencyReconcilePending(pending bool) {
	if q == nil {
		return
	}
	q.mu.Lock()
	q.dependencyReconcilePending = pending
	q.mu.Unlock()
	if pending {
		q.notify()
	}
}

func (q *maintenanceQueue) dependencyReconcileRequired() bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dependencyReconcilePending
}

func (q *maintenanceQueue) hasQueuedCandidates() bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue) > 0
}

func (q *maintenanceQueue) hasEnabledCandidates(genericEnabled, webDeadEnabled bool) bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, candidate := range q.queue {
		if authMaintenanceCandidateEnabled(candidate, genericEnabled, webDeadEnabled) {
			return true
		}
	}
	return false
}

func (q *maintenanceQueue) hasReadyCandidates(genericEnabled, webDeadEnabled bool, now time.Time) bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, candidate := range q.queue {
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
		s.maintenance.setDependencyReconcilePending(true)
	} else {
		s.maintenance.setDependencyReconcilePending(false)
	}
	if s.reconcileUsageStatistics(reason) > 0 {
		s.persistUsageStatistics("auth-maintenance-checkpoint")
	}
}

func (q *maintenanceQueue) candidateQueued(candidate authMaintenanceCandidate) bool {
	if q == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" {
		return false
	}
	q.ensure()
	q.mu.Lock()
	defer q.mu.Unlock()
	_, exists := q.pending[key]
	return exists
}

func (q *maintenanceQueue) candidateQueuedForEnabledPolicy(candidate authMaintenanceCandidate, genericEnabled, webDeadEnabled bool) bool {
	if q == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" {
		return false
	}
	q.ensure()
	q.mu.Lock()
	defer q.mu.Unlock()
	for index, queued := range q.queue {
		if strings.TrimSpace(queued.Key) != key {
			continue
		}
		if isChatGPTWebDeadMaintenanceCandidate(candidate) && !isChatGPTWebDeadMaintenanceCandidate(queued) {
			q.queue = slices.Delete(q.queue, index, index+1)
			delete(q.pending, key)
			q.cancelActiveLocked(key)
			return false
		}
		if authMaintenanceCandidateEnabled(queued, genericEnabled, webDeadEnabled) {
			return true
		}
		q.queue = slices.Delete(q.queue, index, index+1)
		delete(q.pending, key)
		q.cancelActiveLocked(key)
		return false
	}
	_, exists := q.pending[key]
	if !exists && isChatGPTWebDeadMaintenanceCandidate(candidate) {
		q.cancelActiveLocked(key)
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
	removed, canceled, generation := s.maintenance.cancelKey(key)
	// A queued retry is not mutating persistence, so its quarantine can be
	// cleared immediately. An in-flight delete owns its generation until it
	// observes cancellation or finishes, preventing a crash-recovery gap.
	if generation != nil {
		canceled.Key = key
		errClear := s.clearAuthMaintenanceDeleteQuarantine(canceled, generation)
		s.maintenance.finishClearing(key, generation, errClear)
		if errClear != nil {
			log.WithError(errClear).Warnf("failed to clear canceled auth maintenance quarantine for %s", canceled.Path)
		}
	}
	return removed
}

func (q *maintenanceQueue) cancelKey(key string) (bool, authMaintenanceCandidate, *authfileguard.DeleteGeneration) {
	q.ensure()
	q.mu.Lock()

	removed := false
	var canceled authMaintenanceCandidate
	queued := false
	filtered := q.queue[:0]
	for _, candidate := range q.queue {
		if strings.TrimSpace(candidate.Key) == key {
			removed = true
			canceled = candidate
			queued = true
			continue
		}
		filtered = append(filtered, candidate)
	}
	clear(q.queue[len(filtered):])
	q.queue = filtered
	if _, exists := q.pending[key]; exists {
		delete(q.pending, key)
		removed = true
	}
	q.cancelActiveLocked(key)
	generation := q.deleteGenerations[key]
	if generation != nil && queued {
		delete(q.deleteGenerations, key)
		q.deleteClearing[key] = generation
	}
	q.mu.Unlock()
	if !queued {
		generation = nil
	}
	return removed, canceled, generation
}

func (q *maintenanceQueue) finishClearing(key string, generation *authfileguard.DeleteGeneration, errClear error) {
	q.mu.Lock()
	if q.deleteClearing[key] == generation {
		delete(q.deleteClearing, key)
		if errClear != nil && q.deleteGenerations[key] == nil {
			q.deleteGenerations[key] = generation
		}
	}
	q.mu.Unlock()
	q.notify()
}

type maintenanceAttempt struct {
	id       uint64
	canceled bool
}

func (q *maintenanceQueue) cancelActiveLocked(key string) {
	if attempt, ok := q.inFlight[key]; ok {
		attempt.canceled = true
		q.inFlight[key] = attempt
	}
}

func (q *maintenanceQueue) canceledLocked(key string, generation uint64) bool {
	attempt := q.inFlight[key]
	return attempt.canceled || (generation != 0 && attempt.id != generation)
}

// A direct deletion also needs an identity so re-enabling the credential
// while the store is blocked can still cancel the delete.
func (q *maintenanceQueue) claimDirect(c authMaintenanceCandidate) (authMaintenanceCandidate, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, busy := q.inFlight[strings.TrimSpace(c.Key)]; busy {
		return c, false
	}
	return q.beginLocked(c), true
}

// A dequeue leases the canonical key until completion or explicit cancellation.
func (q *maintenanceQueue) beginLocked(c authMaintenanceCandidate) authMaintenanceCandidate {
	key := strings.TrimSpace(c.Key)
	if q.inFlight == nil {
		q.inFlight = make(map[string]maintenanceAttempt)
	}
	q.nextAttempt++
	if q.nextAttempt == 0 {
		q.nextAttempt++
	}
	c.Generation = q.nextAttempt
	q.inFlight[key] = maintenanceAttempt{id: c.Generation}
	return c
}

func (q *maintenanceQueue) finish(c authMaintenanceCandidate) {
	key := strings.TrimSpace(c.Key)
	q.mu.Lock()
	if q.inFlight[key].id == c.Generation {
		delete(q.inFlight, key)
	}
	q.mu.Unlock()
}

func (q *maintenanceQueue) candidateCanceled(candidate authMaintenanceCandidate) bool {
	if q == nil {
		return false
	}
	key := strings.TrimSpace(candidate.Key)
	if key == "" {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.canceledLocked(key, candidate.Generation)
}

func (q *maintenanceQueue) deleteGeneration(candidate authMaintenanceCandidate, expectedHash string) (*authfileguard.DeleteGeneration, bool, error) {
	if q == nil {
		return nil, false, errors.New("auth maintenance service is unavailable")
	}
	key := strings.TrimSpace(candidate.Key)
	expectedHash = strings.TrimSpace(expectedHash)
	if key == "" || expectedHash == "" {
		return nil, false, errors.New("auth maintenance deletion identity is incomplete")
	}
	q.ensure()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.deleteClearing[key] != nil {
		return nil, false, authfileguard.ErrDeleteGenerationUncertain
	}
	if generation := q.deleteGenerations[key]; generation != nil {
		if generation.ExpectedHash() != expectedHash {
			return nil, false, authfileguard.ErrPersistGenerationStale
		}
		return generation, false, nil
	}
	generation := authfileguard.NewDeleteGeneration(expectedHash)
	q.deleteGenerations[key] = generation
	return generation, true, nil
}

func (q *maintenanceQueue) forgetDeleteGeneration(candidate authMaintenanceCandidate, generation *authfileguard.DeleteGeneration) {
	if q == nil || generation == nil {
		return
	}
	key := strings.TrimSpace(candidate.Key)
	q.mu.Lock()
	if q.deleteGenerations[key] == generation {
		delete(q.deleteGenerations, key)
	}
	q.mu.Unlock()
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
	s.maintenance.forgetDeleteGeneration(candidate, generation)
	return nil
}

func authMaintenanceExpectedSourceHash(contents []byte) string {
	if hash, errHash := coreauth.CanonicalSourceHashFromBytes(contents); errHash == nil && strings.TrimSpace(hash) != "" {
		return hash
	}
	return coreauth.SourceHashFromBytes(contents)
}

func (q *maintenanceQueue) markStagedPath(path string) {
	if q == nil {
		return
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return
	}
	q.ensure()
	q.mu.Lock()
	q.staged[path]++
	q.mu.Unlock()
}

func (q *maintenanceQueue) unmarkStagedPath(path string) {
	if q == nil {
		return
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if count, ok := q.staged[path]; ok {
		if count <= 1 {
			delete(q.staged, path)
			return
		}
		q.staged[path] = count - 1
	}
}

func (q *maintenanceQueue) releaseStagedPath(path string) {
	if q == nil {
		return
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return
	}
	time.AfterFunc(authMaintenanceStagedIgnoreWindow, func() {
		q.unmarkStagedPath(path)
	})
}

func (q *maintenanceQueue) pathStaged(path string) bool {
	if q == nil {
		return false
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.staged[path] > 0
}

func authMaintenancePathsEqual(first, second string) bool {
	first = authfileguard.PathIdentity(first)
	second = authfileguard.PathIdentity(second)
	return first != "" && first == second
}
