package cliproxy

import (
	"context"
	"sort"
	"strings"
	"sync"
)

// modelSyncQueue owns task identity, deduplication and worker generations.
// Callback execution never holds mu.
type modelSyncQueue struct {
	// mu protects the background model sync worker pool state.
	mu sync.Mutex

	// cancel stops the optional background model sync workers.
	cancel context.CancelFunc

	// done is closed when the model sync workers exit.
	done chan struct{}

	// generation prevents workers from a stopped pool from completing
	// tasks retained for a newer pool.
	generation uint64

	// nextEpoch assigns a unique lifecycle to each auth sync task.
	nextEpoch uint64

	// queue carries auth IDs that need registry and scheduler resync.
	queue chan string

	// pending deduplicates queued or running auth sync tasks.
	pending map[string]modelSyncTaskState

	// overflow retains deduplicated tasks while queue is full.
	overflow modelSyncBacklog
}

type modelSyncTaskState struct {
	epoch              uint64
	installationID     string
	importOnly         bool
	nextEpoch          uint64
	nextInstallationID string
	nextImportOnly     bool
	queued             bool
	running            bool
	dirty              bool
}

func (s *Service) enqueueModelSync(authID string) bool {
	return s.enqueueModelSyncTask(authID, false)
}

func (s *Service) enqueueModelSyncTask(authID string, retainWhenStopped bool) bool {
	if s == nil {
		return false
	}
	installationID := ""
	if s.coreManager != nil {
		if current, ok := s.coreManager.GetByID(strings.TrimSpace(authID)); ok && current != nil {
			installationID = current.RuntimeInstallationID()
		}
	}
	return s.modelSync.enqueue(authID, installationID, retainWhenStopped)
}

func (q *modelSyncQueue) enqueue(
	authID string,
	installationID string,
	retainWhenStopped bool,
) bool {
	return q.enqueueWithKind(authID, installationID, retainWhenStopped, false)
}

func (q *modelSyncQueue) enqueueImport(
	authID string,
	installationID string,
	retainWhenStopped bool,
) bool {
	return q.enqueueWithKind(authID, installationID, retainWhenStopped, true)
}

func (q *modelSyncQueue) enqueueWithKind(
	authID string,
	installationID string,
	retainWhenStopped bool,
	importOnly bool,
) bool {
	if q == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	installationID = strings.TrimSpace(installationID)
	if authID == "" {
		return false
	}
	q.mu.Lock()
	if q.pending == nil {
		q.pending = make(map[string]modelSyncTaskState)
	}
	if q.queue == nil || q.cancel == nil {
		if !retainWhenStopped {
			q.mu.Unlock()
			return false
		}
		if state, exists := q.pending[authID]; exists {
			if installationID != "" && installationID != state.installationID {
				state = modelSyncTaskState{
					epoch:          q.nextEpochLocked(),
					installationID: installationID,
					importOnly:     importOnly,
				}
			} else if !importOnly {
				state.importOnly = false
			}
			state.running = false
			state.queued = true
			state.dirty = false
			q.pending[authID] = state
			q.overflow.push(authID)
		} else {
			state := modelSyncTaskState{
				epoch:          q.nextEpochLocked(),
				installationID: installationID,
				importOnly:     importOnly,
				queued:         true,
			}
			q.pending[authID] = state
			q.overflow.push(authID)
		}
		q.mu.Unlock()
		return true
	}
	if state, exists := q.pending[authID]; exists {
		if installationID != "" && installationID != state.installationID {
			if state.running {
				if installationID != state.nextInstallationID {
					state.nextEpoch = q.nextEpochLocked()
					state.nextInstallationID = installationID
					state.nextImportOnly = importOnly
				} else if !importOnly {
					state.nextImportOnly = false
				}
				state.dirty = true
				q.pending[authID] = state
				q.mu.Unlock()
				return true
			}
			alreadyDispatched := state.queued
			q.pending[authID] = modelSyncTaskState{
				epoch:          q.nextEpochLocked(),
				installationID: installationID,
				importOnly:     importOnly,
				queued:         true,
			}
			if !alreadyDispatched {
				q.promoteOverflowLocked()
				select {
				case q.queue <- authID:
				default:
					q.overflow.push(authID)
				}
			}
			q.mu.Unlock()
			return true
		}
		if state.running {
			if !importOnly {
				state.importOnly = false
				state.dirty = true
			}
			q.pending[authID] = state
		} else if !importOnly && state.importOnly {
			state.importOnly = false
			q.pending[authID] = state
		}
		q.mu.Unlock()
		return true
	}
	q.pending[authID] = modelSyncTaskState{
		epoch:          q.nextEpochLocked(),
		installationID: installationID,
		importOnly:     importOnly,
		queued:         true,
	}
	q.promoteOverflowLocked()
	select {
	case q.queue <- authID:
		q.mu.Unlock()
		return true
	default:
		q.overflow.push(authID)
		q.mu.Unlock()
		return true
	}
}

func (q *modelSyncQueue) promoteOverflowLocked() {
	for q.overflow.first != "" {
		id := q.overflow.first
		if task, exists := q.pending[id]; exists && task.queued {
			select {
			case q.queue <- id:
			default:
				return
			}
		}
		q.overflow.remove(id)
	}
}

func (q *modelSyncQueue) nextEpochLocked() uint64 {
	q.nextEpoch++
	if q.nextEpoch == 0 {
		q.nextEpoch++
	}
	return q.nextEpoch
}

func (q *modelSyncQueue) cancelTask(authID string) {
	q.cancelIfEpoch(authID, q.taskEpoch(authID))
}

func (q *modelSyncQueue) taskEpoch(authID string) uint64 {
	if q == nil {
		return 0
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	state := q.pending[authID]
	if state.nextEpoch != 0 {
		return state.nextEpoch
	}
	return state.epoch
}

func (q *modelSyncQueue) cancelIfEpoch(authID string, epoch uint64) {
	if q == nil || epoch == 0 {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	q.mu.Lock()
	state, pending := q.pending[authID]
	if !pending {
		q.mu.Unlock()
		return
	}
	if state.nextEpoch == epoch {
		state.nextEpoch = 0
		state.nextInstallationID = ""
		q.pending[authID] = state
		q.mu.Unlock()
		return
	}
	if state.epoch != epoch || state.nextEpoch != 0 {
		q.mu.Unlock()
		return
	}
	delete(q.pending, authID)
	q.overflow.remove(authID)
	q.promoteOverflowLocked()
	q.mu.Unlock()
}

func (q *modelSyncQueue) cancelQueuedImports() {
	if q == nil {
		return
	}
	q.mu.Lock()
	for authID, state := range q.pending {
		if state.queued && state.importOnly {
			delete(q.pending, authID)
			q.overflow.remove(authID)
			continue
		}
		if state.nextEpoch != 0 && state.nextImportOnly {
			state.nextEpoch = 0
			state.nextInstallationID = ""
			state.nextImportOnly = false
			state.dirty = false
			q.pending[authID] = state
		}
	}
	q.promoteOverflowLocked()
	q.mu.Unlock()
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
	s.modelSync.cancelQueuedImports()
}

func (q *modelSyncQueue) begin(authID string, generation uint64) (uint64, bool) {
	epoch, _, ok := q.beginWithKind(authID, generation)
	return epoch, ok
}

func (q *modelSyncQueue) beginWithKind(authID string, generation uint64) (uint64, bool, bool) {
	if q == nil {
		return 0, false, false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return 0, false, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if generation != q.generation {
		return 0, false, false
	}
	state, exists := q.pending[authID]
	if !exists || !state.queued {
		q.promoteOverflowLocked()
		return 0, false, false
	}
	state.queued = false
	state.running = true
	state.dirty = false
	q.pending[authID] = state
	return state.epoch, state.importOnly, true
}

func (q *modelSyncQueue) complete(
	authID string,
	epoch uint64,
	generation uint64,
	allowImmediateRetry bool,
) bool {
	if q == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if generation != q.generation {
		return false
	}
	state, exists := q.pending[authID]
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
		q.pending[authID] = state
		q.promoteOverflowLocked()
		select {
		case q.queue <- authID:
		default:
			q.overflow.push(authID)
		}
		return false
	}
	if state.dirty && allowImmediateRetry {
		state.dirty = false
		q.pending[authID] = state
		return true
	}
	if state.dirty {
		state.dirty = false
		state.running = false
		state.queued = true
		q.pending[authID] = state
		q.promoteOverflowLocked()
		select {
		case q.queue <- authID:
		default:
			q.overflow.push(authID)
		}
		return false
	}
	delete(q.pending, authID)
	q.promoteOverflowLocked()
	return false
}

func (s *Service) startModelSyncLoop(parent context.Context) {
	if s != nil {
		s.modelSync.start(parent, s.syncAuthModelsForGeneration)
	}
}

func (q *modelSyncQueue) start(parent context.Context, run func(context.Context, string, uint64)) {
	q.mu.Lock()
	if q.done != nil {
		select {
		case <-q.done:
			if q.cancel != nil {
				q.cancel()
			}
			q.cancel = nil
			q.done = nil
			q.queue = nil
		default:
		}
	}
	if q.cancel != nil {
		q.mu.Unlock()
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	queue := make(chan string, defaultModelSyncQueueSize)
	done := make(chan struct{})
	q.generation++
	generation := q.generation
	if q.pending == nil {
		q.pending = make(map[string]modelSyncTaskState)
	}
	q.overflow = modelSyncBacklog{}
	pendingIDs := make([]string, 0, len(q.pending))
	for authID, state := range q.pending {
		if state.nextEpoch != 0 {
			state.epoch = state.nextEpoch
			state.installationID = state.nextInstallationID
			state.importOnly = state.nextImportOnly
			state.nextEpoch = 0
			state.nextInstallationID = ""
			state.nextImportOnly = false
		}
		if state.epoch == 0 {
			state.epoch = q.nextEpochLocked()
		}
		state.queued = true
		state.running = false
		state.dirty = false
		q.pending[authID] = state
		pendingIDs = append(pendingIDs, authID)
	}
	sort.Strings(pendingIDs)
	for _, authID := range pendingIDs {
		q.overflow.push(authID)
	}
	q.cancel = cancel
	q.done = done
	q.queue = queue
	q.promoteOverflowLocked()
	q.mu.Unlock()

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
						run(ctx, authID, generation)
					}
				}
			}()
		}
		workers.Wait()
	}()
}

func (q *modelSyncQueue) stop() {
	if q == nil {
		return
	}
	q.mu.Lock()
	cancel := q.cancel
	done := q.done
	if cancel != nil {
		q.generation++
	}
	q.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	q.mu.Lock()
	if q.done == done {
		q.cancel = nil
		q.done = nil
		q.queue = nil
	}
	q.mu.Unlock()
}
