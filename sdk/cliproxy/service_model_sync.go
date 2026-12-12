package cliproxy

import (
	"context"
	"sort"
	"strings"
	"sync"
)

func (s *Service) enqueueModelSync(authID string) bool {
	return s.enqueueModelSyncTask(authID, false)
}

func (s *Service) enqueueModelSyncTask(authID string, retainWhenStopped bool) bool {
	installationID := ""
	if s != nil && s.coreManager != nil {
		if current, ok := s.coreManager.GetByID(strings.TrimSpace(authID)); ok && current != nil {
			installationID = current.RuntimeInstallationID()
		}
	}
	return s.enqueueModelSyncTaskForInstallation(authID, installationID, retainWhenStopped)
}

func (s *Service) enqueueModelSyncTaskForInstallation(
	authID string,
	installationID string,
	retainWhenStopped bool,
) bool {
	return s.enqueueModelSyncTaskForInstallationKind(authID, installationID, retainWhenStopped, false)
}

func (s *Service) enqueueImportModelSyncTaskForInstallation(
	authID string,
	installationID string,
	retainWhenStopped bool,
) bool {
	return s.enqueueModelSyncTaskForInstallationKind(authID, installationID, retainWhenStopped, true)
}

func (s *Service) enqueueModelSyncTaskForInstallationKind(
	authID string,
	installationID string,
	retainWhenStopped bool,
	importOnly bool,
) bool {
	if s == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	installationID = strings.TrimSpace(installationID)
	if authID == "" {
		return false
	}
	s.modelSyncMu.Lock()
	if s.modelSyncPending == nil {
		s.modelSyncPending = make(map[string]modelSyncTaskState)
	}
	if s.modelSyncOverflowSet == nil {
		s.modelSyncOverflowSet = make(map[string]struct{})
	}
	if s.modelSyncQueue == nil || s.modelSyncCancel == nil {
		if !retainWhenStopped {
			s.modelSyncMu.Unlock()
			return false
		}
		if state, exists := s.modelSyncPending[authID]; exists {
			if installationID != "" && installationID != state.installationID {
				state = modelSyncTaskState{
					epoch:          s.nextModelSyncEpochLocked(),
					installationID: installationID,
					importOnly:     importOnly,
				}
			} else if !importOnly {
				state.importOnly = false
			}
			state.running = false
			state.queued = true
			state.dirty = false
			s.modelSyncPending[authID] = state
			s.enqueueModelSyncOverflowLocked(authID)
		} else {
			state := modelSyncTaskState{
				epoch:          s.nextModelSyncEpochLocked(),
				installationID: installationID,
				importOnly:     importOnly,
				queued:         true,
			}
			s.modelSyncPending[authID] = state
			s.enqueueModelSyncOverflowLocked(authID)
		}
		s.modelSyncMu.Unlock()
		return true
	}
	if state, exists := s.modelSyncPending[authID]; exists {
		if installationID != "" && installationID != state.installationID {
			if state.running {
				if installationID != state.nextInstallationID {
					state.nextEpoch = s.nextModelSyncEpochLocked()
					state.nextInstallationID = installationID
					state.nextImportOnly = importOnly
				} else if !importOnly {
					state.nextImportOnly = false
				}
				state.dirty = true
				s.modelSyncPending[authID] = state
				s.modelSyncMu.Unlock()
				return true
			}
			alreadyDispatched := state.queued
			s.modelSyncPending[authID] = modelSyncTaskState{
				epoch:          s.nextModelSyncEpochLocked(),
				installationID: installationID,
				importOnly:     importOnly,
				queued:         true,
			}
			if !alreadyDispatched {
				s.promoteModelSyncOverflowLocked()
				select {
				case s.modelSyncQueue <- authID:
				default:
					s.enqueueModelSyncOverflowLocked(authID)
				}
			}
			s.modelSyncMu.Unlock()
			return true
		}
		if state.running {
			if !importOnly {
				state.importOnly = false
				state.dirty = true
			}
			s.modelSyncPending[authID] = state
		} else if !importOnly && state.importOnly {
			state.importOnly = false
			s.modelSyncPending[authID] = state
		}
		s.modelSyncMu.Unlock()
		return true
	}
	s.modelSyncPending[authID] = modelSyncTaskState{
		epoch:          s.nextModelSyncEpochLocked(),
		installationID: installationID,
		importOnly:     importOnly,
		queued:         true,
	}
	s.promoteModelSyncOverflowLocked()
	select {
	case s.modelSyncQueue <- authID:
		s.modelSyncMu.Unlock()
		return true
	default:
		s.enqueueModelSyncOverflowLocked(authID)
		s.modelSyncMu.Unlock()
		return true
	}
}

func (s *Service) promoteModelSyncOverflowLocked() {
	s.ensureModelSyncOverflowTokensLocked()
	for len(s.modelSyncOverflow) > 0 {
		authID := s.modelSyncOverflow[0]
		token := s.modelSyncOverflowTokens[0]
		currentToken, current := s.modelSyncOverflowToken[authID]
		if !current || currentToken != token {
			s.popModelSyncOverflowLocked()
			continue
		}
		state, pending := s.modelSyncPending[authID]
		if !pending || !state.queued {
			s.popModelSyncOverflowLocked()
			continue
		}
		select {
		case s.modelSyncQueue <- authID:
			s.popModelSyncOverflowLocked()
		default:
			return
		}
	}
}

func (s *Service) enqueueModelSyncOverflowLocked(authID string) {
	if authID == "" {
		return
	}
	if s.modelSyncOverflowSet == nil {
		s.modelSyncOverflowSet = make(map[string]struct{})
	}
	if s.modelSyncOverflowToken == nil {
		s.modelSyncOverflowToken = make(map[string]uint64)
	}
	if _, exists := s.modelSyncOverflowSet[authID]; exists {
		return
	}
	s.modelSyncOverflowNextToken++
	if s.modelSyncOverflowNextToken == 0 {
		s.modelSyncOverflowNextToken++
	}
	token := s.modelSyncOverflowNextToken
	s.modelSyncOverflowSet[authID] = struct{}{}
	s.modelSyncOverflowToken[authID] = token
	s.modelSyncOverflow = append(s.modelSyncOverflow, authID)
	s.modelSyncOverflowTokens = append(s.modelSyncOverflowTokens, token)
}

func (s *Service) popModelSyncOverflowLocked() {
	if len(s.modelSyncOverflow) == 0 {
		return
	}
	authID := s.modelSyncOverflow[0]
	token := uint64(0)
	if len(s.modelSyncOverflowTokens) > 0 {
		token = s.modelSyncOverflowTokens[0]
		s.modelSyncOverflowTokens = s.modelSyncOverflowTokens[1:]
	}
	s.modelSyncOverflow = s.modelSyncOverflow[1:]
	if current, ok := s.modelSyncOverflowToken[authID]; ok && current == token {
		delete(s.modelSyncOverflowToken, authID)
		delete(s.modelSyncOverflowSet, authID)
	}
}

func (s *Service) invalidateModelSyncOverflowLocked(authID string) {
	delete(s.modelSyncOverflowSet, authID)
	delete(s.modelSyncOverflowToken, authID)
}

func (s *Service) ensureModelSyncOverflowTokensLocked() {
	if len(s.modelSyncOverflowTokens) == len(s.modelSyncOverflow) {
		return
	}
	s.modelSyncOverflowTokens = s.modelSyncOverflowTokens[:0]
	if s.modelSyncOverflowToken == nil {
		s.modelSyncOverflowToken = make(map[string]uint64)
	} else {
		clear(s.modelSyncOverflowToken)
	}
	for _, authID := range s.modelSyncOverflow {
		s.modelSyncOverflowNextToken++
		if s.modelSyncOverflowNextToken == 0 {
			s.modelSyncOverflowNextToken++
		}
		token := s.modelSyncOverflowNextToken
		s.modelSyncOverflowTokens = append(s.modelSyncOverflowTokens, token)
		if _, active := s.modelSyncOverflowSet[authID]; active {
			s.modelSyncOverflowToken[authID] = token
		}
	}
}

func (s *Service) nextModelSyncEpochLocked() uint64 {
	s.modelSyncNextEpoch++
	if s.modelSyncNextEpoch == 0 {
		s.modelSyncNextEpoch++
	}
	return s.modelSyncNextEpoch
}

func (s *Service) cancelModelSyncTask(authID string) {
	s.cancelModelSyncTaskIfEpoch(authID, s.modelSyncTaskEpoch(authID))
}

func (s *Service) modelSyncTaskEpoch(authID string) uint64 {
	if s == nil {
		return 0
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return 0
	}
	s.modelSyncMu.Lock()
	defer s.modelSyncMu.Unlock()
	state := s.modelSyncPending[authID]
	if state.nextEpoch != 0 {
		return state.nextEpoch
	}
	return state.epoch
}

func (s *Service) cancelModelSyncTaskIfEpoch(authID string, epoch uint64) {
	if s == nil || epoch == 0 {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.modelSyncMu.Lock()
	state, pending := s.modelSyncPending[authID]
	if !pending {
		s.modelSyncMu.Unlock()
		return
	}
	if state.nextEpoch == epoch {
		state.nextEpoch = 0
		state.nextInstallationID = ""
		s.modelSyncPending[authID] = state
		s.modelSyncMu.Unlock()
		return
	}
	if state.epoch != epoch || state.nextEpoch != 0 {
		s.modelSyncMu.Unlock()
		return
	}
	delete(s.modelSyncPending, authID)
	s.invalidateModelSyncOverflowLocked(authID)
	s.promoteModelSyncOverflowLocked()
	s.modelSyncMu.Unlock()
}

func (s *Service) cancelQueuedImportModelSyncTasks() {
	if s == nil {
		return
	}
	s.modelSyncMu.Lock()
	for authID, state := range s.modelSyncPending {
		if state.queued && state.importOnly {
			delete(s.modelSyncPending, authID)
			s.invalidateModelSyncOverflowLocked(authID)
			continue
		}
		if state.nextEpoch != 0 && state.nextImportOnly {
			state.nextEpoch = 0
			state.nextInstallationID = ""
			state.nextImportOnly = false
			state.dirty = false
			s.modelSyncPending[authID] = state
		}
	}
	s.promoteModelSyncOverflowLocked()
	s.modelSyncMu.Unlock()
}

func (s *Service) applyChatGPTWebImportModelValidationConfig(ctx context.Context, enabled bool) {
	if s == nil {
		return
	}
	previous := s.chatGPTWebImportModelsEnabled.Swap(enabled)
	if previous == enabled {
		return
	}
	if enabled {
		s.restoreChatGPTWebImportModelIntents(ctx)
		return
	}
	s.cancelQueuedImportModelSyncTasks()
}

func (s *Service) beginModelSyncTask(authID string, generation uint64) (uint64, bool) {
	epoch, _, ok := s.beginModelSyncTaskWithKind(authID, generation)
	return epoch, ok
}

func (s *Service) beginModelSyncTaskWithKind(authID string, generation uint64) (uint64, bool, bool) {
	if s == nil {
		return 0, false, false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return 0, false, false
	}
	s.modelSyncMu.Lock()
	defer s.modelSyncMu.Unlock()
	if generation != s.modelSyncGeneration {
		return 0, false, false
	}
	state, exists := s.modelSyncPending[authID]
	if !exists || !state.queued {
		s.promoteModelSyncOverflowLocked()
		return 0, false, false
	}
	state.queued = false
	state.running = true
	state.dirty = false
	s.modelSyncPending[authID] = state
	return state.epoch, state.importOnly, true
}

func (s *Service) completeModelSyncTask(
	authID string,
	epoch uint64,
	generation uint64,
	allowImmediateRetry bool,
) bool {
	if s == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false
	}
	s.modelSyncMu.Lock()
	defer s.modelSyncMu.Unlock()
	if generation != s.modelSyncGeneration {
		return false
	}
	state, exists := s.modelSyncPending[authID]
	if !exists || state.epoch != epoch || !state.running {
		return false
	}
	if state.nextEpoch != 0 {
		state.epoch = state.nextEpoch
		state.installationID = state.nextInstallationID
		state.importOnly = state.nextImportOnly
		state.nextEpoch = 0
		state.nextInstallationID = ""
		state.nextImportOnly = false
		state.running = false
		state.queued = true
		state.dirty = false
		s.modelSyncPending[authID] = state
		s.promoteModelSyncOverflowLocked()
		select {
		case s.modelSyncQueue <- authID:
		default:
			s.enqueueModelSyncOverflowLocked(authID)
		}
		return false
	}
	if state.dirty && allowImmediateRetry {
		state.dirty = false
		s.modelSyncPending[authID] = state
		return true
	}
	if state.dirty {
		state.dirty = false
		state.running = false
		state.queued = true
		s.modelSyncPending[authID] = state
		s.promoteModelSyncOverflowLocked()
		select {
		case s.modelSyncQueue <- authID:
		default:
			s.enqueueModelSyncOverflowLocked(authID)
		}
		return false
	}
	delete(s.modelSyncPending, authID)
	s.promoteModelSyncOverflowLocked()
	return false
}

func (s *Service) startModelSyncLoop(parent context.Context) {
	if s == nil {
		return
	}
	s.modelSyncMu.Lock()
	if s.modelSyncDone != nil {
		select {
		case <-s.modelSyncDone:
			if s.modelSyncCancel != nil {
				s.modelSyncCancel()
			}
			s.modelSyncCancel = nil
			s.modelSyncDone = nil
			s.modelSyncQueue = nil
		default:
		}
	}
	if s.modelSyncCancel != nil {
		s.modelSyncMu.Unlock()
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	queue := make(chan string, defaultModelSyncQueueSize)
	done := make(chan struct{})
	s.modelSyncGeneration++
	generation := s.modelSyncGeneration
	if s.modelSyncPending == nil {
		s.modelSyncPending = make(map[string]modelSyncTaskState)
	}
	s.modelSyncOverflow = s.modelSyncOverflow[:0]
	s.modelSyncOverflowTokens = s.modelSyncOverflowTokens[:0]
	clear(s.modelSyncOverflowSet)
	clear(s.modelSyncOverflowToken)
	pendingIDs := make([]string, 0, len(s.modelSyncPending))
	for authID, state := range s.modelSyncPending {
		if state.nextEpoch != 0 {
			state.epoch = state.nextEpoch
			state.installationID = state.nextInstallationID
			state.importOnly = state.nextImportOnly
			state.nextEpoch = 0
			state.nextInstallationID = ""
			state.nextImportOnly = false
		}
		if state.epoch == 0 {
			state.epoch = s.nextModelSyncEpochLocked()
		}
		state.queued = true
		state.running = false
		state.dirty = false
		s.modelSyncPending[authID] = state
		pendingIDs = append(pendingIDs, authID)
	}
	sort.Strings(pendingIDs)
	for _, authID := range pendingIDs {
		s.enqueueModelSyncOverflowLocked(authID)
	}
	s.modelSyncCancel = cancel
	s.modelSyncDone = done
	s.modelSyncQueue = queue
	s.promoteModelSyncOverflowLocked()
	s.modelSyncMu.Unlock()

	go func() {
		defer close(done)
		var workers sync.WaitGroup
		for i := 0; i < defaultModelSyncWorkers; i++ {
			workers.Add(1)
			go func() {
				defer workers.Done()
				for {
					select {
					case <-ctx.Done():
						return
					case authID := <-queue:
						s.syncAuthModelsForGeneration(ctx, authID, generation)
					}
				}
			}()
		}
		workers.Wait()
	}()
}

func (s *Service) stopModelSyncLoop() {
	if s == nil {
		return
	}
	s.modelSyncMu.Lock()
	cancel := s.modelSyncCancel
	done := s.modelSyncDone
	if cancel != nil {
		s.modelSyncGeneration++
	}
	s.modelSyncMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	s.modelSyncMu.Lock()
	if s.modelSyncDone == done {
		s.modelSyncCancel = nil
		s.modelSyncDone = nil
		s.modelSyncQueue = nil
	}
	s.modelSyncMu.Unlock()
}
