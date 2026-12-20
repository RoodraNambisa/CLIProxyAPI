package executor

import (
	"container/heap"
	"sort"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type chatGPTWebAccountInfoSchedule struct {
	key   string
	due   time.Time
	work  chatGPTWebAccountInfoWork
	seq   uint64
	index int
}

type chatGPTWebAccountInfoScheduleHeap []*chatGPTWebAccountInfoSchedule

func (h chatGPTWebAccountInfoScheduleHeap) Len() int { return len(h) }
func (h chatGPTWebAccountInfoScheduleHeap) Less(i, j int) bool {
	if h[i].due.Equal(h[j].due) {
		return h[i].seq < h[j].seq
	}
	return h[i].due.Before(h[j].due)
}
func (h chatGPTWebAccountInfoScheduleHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *chatGPTWebAccountInfoScheduleHeap) Push(value any) {
	item := value.(*chatGPTWebAccountInfoSchedule)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *chatGPTWebAccountInfoScheduleHeap) Pop() any {
	old := *h
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	*h = old[:last]
	item.index = -1
	return item
}

func (runtime *chatGPTWebAccountInfoRuntime) scheduleLocked(key string, due time.Time, work chatGPTWebAccountInfoWork) bool {
	key = strings.TrimSpace(key)
	if runtime.closed || key == "" {
		return false
	}
	if !runtime.prepareWorkTargetForCommitLocked(&work) {
		return false
	}
	acquiredEpoch := work.epochRef == nil
	runtime.assignWorkEpochLocked(&work)
	if !runtime.workEpochCurrentLocked(work) {
		if acquiredEpoch {
			runtime.releaseWorkEpochLocked(work)
		}
		return false
	}
	runtime.schedule++
	if entry := runtime.scheduled[key]; entry != nil {
		wasTask := entry.work.taskID != ""
		isTask := work.taskID != ""
		if !wasTask && isTask && runtime.delayedTasks >= runtime.accountInfoCapacityLocked() {
			if acquiredEpoch {
				runtime.releaseWorkEpochLocked(work)
			}
			return false
		}
		runtime.deletePeriodicPendingLocked(chatGPTWebAccountInfoTargetKey(work.target))
		previousTarget := entry.work.target
		previousWork := entry.work
		runtime.unindexScheduleTargetLocked(entry)
		entry.due = due
		entry.work = work
		entry.seq = runtime.schedule
		runtime.indexScheduleTargetLocked(entry)
		if wasTask != isTask {
			if isTask {
				runtime.delayedTasks++
			} else {
				runtime.delayedTasks--
			}
		}
		if entry.index >= 0 && entry.index < len(runtime.schedules) {
			heap.Fix(&runtime.schedules, entry.index)
		} else {
			heap.Push(&runtime.schedules, entry)
		}
		if chatGPTWebAccountInfoTargetKey(previousTarget) != chatGPTWebAccountInfoTargetKey(work.target) {
			runtime.refreshNextScheduleStateForTargetLocked(previousTarget)
		}
		if previousWork.epochRef != work.epochRef {
			runtime.releaseWorkEpochLocked(previousWork)
		}
		runtime.refreshNextScheduleStateForTargetLocked(work.target)
		runtime.signalScheduler()
		return true
	}
	if work.taskID != "" && runtime.delayedTasks >= runtime.accountInfoCapacityLocked() {
		if acquiredEpoch {
			runtime.releaseWorkEpochLocked(work)
		}
		return false
	}
	runtime.deletePeriodicPendingLocked(chatGPTWebAccountInfoTargetKey(work.target))
	entry := &chatGPTWebAccountInfoSchedule{key: key, due: due, work: work, seq: runtime.schedule, index: -1}
	runtime.scheduled[key] = entry
	runtime.indexScheduleTargetLocked(entry)
	if work.taskID != "" {
		runtime.delayedTasks++
	}
	heap.Push(&runtime.schedules, entry)
	runtime.refreshNextScheduleStateForTargetLocked(work.target)
	runtime.signalScheduler()
	return true
}

func (runtime *chatGPTWebAccountInfoRuntime) removeScheduleLocked(key string) *chatGPTWebAccountInfoSchedule {
	entry := runtime.scheduled[strings.TrimSpace(key)]
	if entry == nil {
		return nil
	}
	delete(runtime.scheduled, entry.key)
	runtime.unindexScheduleTargetLocked(entry)
	if entry.work.taskID != "" && runtime.delayedTasks > 0 {
		runtime.delayedTasks--
	}
	if entry.index >= 0 && entry.index < len(runtime.schedules) {
		heap.Remove(&runtime.schedules, entry.index)
	}
	runtime.refreshNextScheduleStateForTargetLocked(entry.work.target)
	runtime.signalScheduler()
	return entry
}

func (runtime *chatGPTWebAccountInfoRuntime) refreshNextScheduleStateLocked(authID string) {
	target := chatgptwebauth.AccountInfoRefreshTarget{AuthID: strings.TrimSpace(authID)}
	target = runtime.bindCurrentTargetLocked(target)
	runtime.refreshNextScheduleStateForTargetLocked(target)
}

func (runtime *chatGPTWebAccountInfoRuntime) refreshNextScheduleStateForTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) {
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if runtimeKey == "" {
		return
	}
	var earliest time.Time
	for _, entry := range runtime.scheduledByTarget[runtimeKey] {
		if entry == nil {
			continue
		}
		if earliest.IsZero() || entry.due.Before(earliest) {
			earliest = entry.due
		}
	}
	state := runtime.states[runtimeKey]
	state.NextRefreshAt = earliest
	runtime.states[runtimeKey] = state
}

func (runtime *chatGPTWebAccountInfoRuntime) indexScheduleTargetLocked(entry *chatGPTWebAccountInfoSchedule) {
	if runtime == nil || entry == nil {
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(entry.work.target)
	if runtimeKey == "" {
		return
	}
	if runtime.scheduledByTarget == nil {
		runtime.scheduledByTarget = make(map[string]map[string]*chatGPTWebAccountInfoSchedule)
	}
	bucket := runtime.scheduledByTarget[runtimeKey]
	if bucket == nil {
		bucket = make(map[string]*chatGPTWebAccountInfoSchedule)
		runtime.scheduledByTarget[runtimeKey] = bucket
	}
	bucket[entry.key] = entry
}

func (runtime *chatGPTWebAccountInfoRuntime) unindexScheduleTargetLocked(entry *chatGPTWebAccountInfoSchedule) {
	if runtime == nil || entry == nil {
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(entry.work.target)
	bucket := runtime.scheduledByTarget[runtimeKey]
	if bucket == nil {
		return
	}
	delete(bucket, entry.key)
	if len(bucket) == 0 {
		delete(runtime.scheduledByTarget, runtimeKey)
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) schedulerLoop() {
	defer runtime.wg.Done()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		runtime.mu.Lock()
		next, ok := runtime.nextScheduleLocked()
		var nextDue time.Time
		if ok {
			nextDue = next.due
		}
		runtime.mu.Unlock()
		if !ok {
			select {
			case <-runtime.ctx.Done():
				return
			case <-runtime.wake:
				continue
			}
		}
		delay := time.Until(nextDue)
		if delay < 0 {
			delay = 0
		}
		timer.Reset(delay)
		select {
		case <-runtime.ctx.Done():
			return
		case <-runtime.wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			continue
		case <-timer.C:
		}

		runtime.mu.Lock()
		now := runtime.currentTime()
		for {
			entry, ready := runtime.nextScheduleLocked()
			if !ready || entry.due.After(now) {
				break
			}
			heap.Pop(&runtime.schedules)
			current := runtime.scheduled[entry.key]
			if current != entry {
				continue
			}
			delete(runtime.scheduled, entry.key)
			runtime.unindexScheduleTargetLocked(entry)
			if entry.work.taskID != "" && runtime.delayedTasks > 0 {
				runtime.delayedTasks--
			}
			runtime.refreshNextScheduleStateForTargetLocked(entry.work.target)
			if !runtime.workEpochCurrentLocked(entry.work) {
				runtime.completeTaskWorkLocked(entry.work, chatGPTWebAccountInfoOutcome{
					status:    chatgptwebauth.AccountInfoResultFailed,
					errorCode: "credential_unavailable",
				})
				runtime.releaseWorkEpochLocked(entry.work)
				continue
			}
			if entry.work.automatic && runtime.automaticRecoveryBlockedLocked(
				chatGPTWebAccountInfoTargetKey(entry.work.target),
			) {
				runtime.releaseWorkEpochLocked(entry.work)
				continue
			}
			enqueued, instanceCurrent := runtime.enqueueForCurrentInstanceLocked(entry.work)
			if !instanceCurrent {
				runtime.completeTaskWorkLocked(entry.work, chatGPTWebAccountInfoOutcome{
					status:    chatgptwebauth.AccountInfoResultFailed,
					errorCode: "credential_unavailable",
				})
				runtime.releaseWorkEpochLocked(entry.work)
				continue
			}
			if !enqueued {
				entry.due = now.Add(30 * time.Second)
				runtime.schedule++
				entry.seq = runtime.schedule
				entry.index = -1
				runtime.scheduled[entry.key] = entry
				runtime.indexScheduleTargetLocked(entry)
				if entry.work.taskID != "" {
					runtime.delayedTasks++
				}
				heap.Push(&runtime.schedules, entry)
				runtime.refreshNextScheduleStateForTargetLocked(entry.work.target)
			}
		}
		runtime.mu.Unlock()
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) nextScheduleLocked() (*chatGPTWebAccountInfoSchedule, bool) {
	for len(runtime.schedules) > 0 {
		entry := runtime.schedules[0]
		if runtime.scheduled[entry.key] == entry {
			return entry, true
		}
		heap.Pop(&runtime.schedules)
	}
	return nil, false
}

func (runtime *chatGPTWebAccountInfoRuntime) signalScheduler() {
	select {
	case runtime.wake <- struct{}{}:
	default:
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) periodicLoop() {
	defer runtime.wg.Done()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		runtime.mu.Lock()
		next := runtime.periodicNextAt
		enabled := runtime.periodicEnabledLocked() && !next.IsZero()
		runtime.mu.Unlock()
		if !enabled {
			select {
			case <-runtime.ctx.Done():
				return
			case <-runtime.periodicWake:
				continue
			}
		}
		delay := next.Sub(runtime.currentTime())
		if delay < 0 {
			delay = 0
		}
		timer.Reset(delay)
		select {
		case <-runtime.ctx.Done():
			return
		case <-runtime.periodicWake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			continue
		case <-timer.C:
			runtime.runPeriodicScan(next)
		}
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) runPeriodicScan(expected time.Time) {
	if runtime == nil {
		return
	}
	runtime.mu.Lock()
	now := runtime.currentTime()
	if !runtime.periodicEnabledLocked() || runtime.periodicNextAt.IsZero() ||
		!runtime.periodicNextAt.Equal(expected) || now.Before(expected) {
		runtime.mu.Unlock()
		return
	}
	generation := runtime.periodicGeneration
	interval := time.Duration(runtime.cfg.PeriodicRefreshMinutes) * time.Minute
	runtime.periodicNextAt = now.Add(interval)
	runtime.mu.Unlock()
	runtime.signalPeriodic()

	targets := runtime.periodicRefreshTargets()
	runtime.mu.Lock()
	if !runtime.periodicEnabledLocked() || runtime.periodicGeneration != generation {
		runtime.mu.Unlock()
		return
	}
	if now = runtime.currentTime(); !runtime.periodicNextAt.After(now) {
		runtime.periodicNextAt = now.Add(interval)
	}
	runtime.enqueuePeriodicTargetsLocked(targets)
	runtime.mu.Unlock()
	runtime.signalPeriodic()
}

func (runtime *chatGPTWebAccountInfoRuntime) periodicRefreshTargets() []chatgptwebauth.AccountInfoRefreshTarget {
	if runtime == nil || runtime.executor == nil || runtime.executor.manager == nil {
		return nil
	}
	auths := runtime.executor.manager.ChatGPTWebAuths()
	targets := make([]chatgptwebauth.AccountInfoRefreshTarget, 0, len(auths))
	for _, auth := range auths {
		if auth == nil || strings.TrimSpace(auth.ID) == "" ||
			!strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) ||
			auth.Disabled || auth.Status == cliproxyauth.StatusDisabled ||
			!auth.LifecycleRefreshable() {
			continue
		}
		if _, errCredential := chatgptwebauth.ParseCredential(auth.Metadata); errCredential != nil {
			continue
		}
		name := strings.TrimSpace(auth.FileName)
		if name == "" {
			name = strings.TrimSpace(auth.ID)
		}
		targets = append(targets, chatgptwebauth.AccountInfoRefreshTarget{
			Name:           name,
			AuthID:         strings.TrimSpace(auth.ID),
			AuthInstanceID: strings.TrimSpace(auth.RuntimeInstanceID()),
		})
	}
	sort.Slice(targets, func(i, j int) bool {
		return chatGPTWebAccountInfoTargetKey(targets[i]) < chatGPTWebAccountInfoTargetKey(targets[j])
	})
	return targets
}

func (runtime *chatGPTWebAccountInfoRuntime) signalPeriodic() {
	select {
	case runtime.periodicWake <- struct{}{}:
	default:
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) periodicEnabledLocked() bool {
	return runtime != nil && runtime.started && !runtime.closed &&
		runtime.cfg.AutomaticRefreshEnabled() && runtime.cfg.PeriodicRefreshMinutes > 0
}

func (runtime *chatGPTWebAccountInfoRuntime) resetPeriodicScheduleLocked() {
	if runtime == nil {
		return
	}
	runtime.periodicGeneration++
	runtime.removePeriodicSchedulesLocked()
	runtime.clearPeriodicPendingLocked()
	if !runtime.periodicEnabledLocked() {
		runtime.periodicNextAt = time.Time{}
		return
	}
	runtime.periodicNextAt = runtime.currentTime().Add(
		time.Duration(runtime.cfg.PeriodicRefreshMinutes) * time.Minute,
	)
}

func (runtime *chatGPTWebAccountInfoRuntime) removePeriodicSchedulesLocked() {
	if runtime == nil {
		return
	}
	keys := make([]string, 0)
	for key := range runtime.scheduled {
		if strings.HasPrefix(key, chatGPTWebAccountInfoPeriodicSchedulePrefix) {
			keys = append(keys, key)
		}
	}
	for _, key := range keys {
		if entry := runtime.removeScheduleLocked(key); entry != nil {
			runtime.releaseWorkEpochLocked(entry.work)
		}
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) enqueuePeriodicTargetsLocked(
	targets []chatgptwebauth.AccountInfoRefreshTarget,
) {
	if runtime == nil || !runtime.periodicEnabledLocked() {
		return
	}
	for _, target := range targets {
		var current bool
		target, current = runtime.resolveCurrentTargetLocked(target)
		if !current {
			continue
		}
		runtimeKey := chatGPTWebAccountInfoTargetKey(target)
		if runtimeKey == "" || runtime.automaticRecoveryBlockedLocked(runtimeKey) ||
			runtime.periodicTargetCoveredLocked(target) {
			continue
		}
		enqueued, current := runtime.enqueueForCurrentInstanceLocked(chatGPTWebAccountInfoWork{
			target:    target,
			attempt:   1,
			automatic: true,
		})
		if enqueued || !current {
			continue
		}
		runtime.addPeriodicPendingLocked(target)
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) periodicTargetCoveredLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) bool {
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if runtimeKey == "" {
		return true
	}
	if runtime.inflight[runtimeKey] > 0 ||
		runtime.pendingTriggers[runtimeKey] != chatGPTWebAccountInfoTriggerNone ||
		runtime.periodicTargetPendingLocked(runtimeKey) {
		return true
	}
	if work := runtime.queuedWorkForTargetLocked(runtimeKey); work != nil {
		work.importOnly = false
		return true
	}
	for _, entry := range runtime.scheduledByTarget[runtimeKey] {
		if entry != nil {
			entry.work.importOnly = false
			return true
		}
	}
	return false
}

func (runtime *chatGPTWebAccountInfoRuntime) addPeriodicPendingLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) {
	if runtime == nil {
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if runtimeKey == "" {
		return
	}
	if runtime.periodicPendingByTarget == nil {
		runtime.periodicPendingByTarget = make(map[string]chatgptwebauth.AccountInfoRefreshTarget)
	}
	if _, exists := runtime.periodicPendingByTarget[runtimeKey]; exists {
		return
	}
	runtime.trackRuntimeTargetLocked(target)
	runtime.periodicPendingByTarget[runtimeKey] = target
	runtime.periodicPendingQueue = append(runtime.periodicPendingQueue, target)
}

func (runtime *chatGPTWebAccountInfoRuntime) periodicTargetPendingLocked(runtimeKey string) bool {
	if runtime == nil || strings.TrimSpace(runtimeKey) == "" {
		return false
	}
	_, exists := runtime.periodicPendingByTarget[strings.TrimSpace(runtimeKey)]
	return exists
}

func (runtime *chatGPTWebAccountInfoRuntime) deletePeriodicPendingLocked(runtimeKey string) {
	if runtime == nil || strings.TrimSpace(runtimeKey) == "" {
		return
	}
	delete(runtime.periodicPendingByTarget, strings.TrimSpace(runtimeKey))
}

func (runtime *chatGPTWebAccountInfoRuntime) drainPeriodicPendingLocked() {
	for runtime.periodicPendingQueueHead < len(runtime.periodicPendingQueue) {
		if !runtime.periodicEnabledLocked() || !runtime.hasAccountInfoCapacityLocked() {
			return
		}
		target := runtime.periodicPendingQueue[runtime.periodicPendingQueueHead]
		runtimeKey := chatGPTWebAccountInfoTargetKey(target)
		stored, exists := runtime.periodicPendingByTarget[runtimeKey]
		runtime.advancePeriodicPendingQueueLocked()
		if !exists || chatGPTWebAccountInfoTargetKey(stored) != runtimeKey {
			continue
		}
		delete(runtime.periodicPendingByTarget, runtimeKey)
		resolved, current := runtime.resolveCurrentTargetLocked(stored)
		if !current || runtime.automaticRecoveryBlockedLocked(runtimeKey) ||
			runtime.periodicTargetCoveredLocked(resolved) {
			continue
		}
		enqueued, current := runtime.enqueueForCurrentInstanceLocked(chatGPTWebAccountInfoWork{
			target:    resolved,
			attempt:   1,
			automatic: true,
		})
		if enqueued || !current {
			continue
		}
		runtime.addPeriodicPendingLocked(resolved)
		return
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) advancePeriodicPendingQueueLocked() {
	if runtime == nil || runtime.periodicPendingQueueHead >= len(runtime.periodicPendingQueue) {
		return
	}
	runtime.periodicPendingQueue[runtime.periodicPendingQueueHead] = chatgptwebauth.AccountInfoRefreshTarget{}
	runtime.periodicPendingQueueHead++
	if runtime.periodicPendingQueueHead == len(runtime.periodicPendingQueue) {
		runtime.periodicPendingQueue = nil
		runtime.periodicPendingQueueHead = 0
		return
	}
	if runtime.periodicPendingQueueHead >= 1024 &&
		runtime.periodicPendingQueueHead*2 >= len(runtime.periodicPendingQueue) {
		remaining := copy(
			runtime.periodicPendingQueue,
			runtime.periodicPendingQueue[runtime.periodicPendingQueueHead:],
		)
		clear(runtime.periodicPendingQueue[remaining:])
		runtime.periodicPendingQueue = runtime.periodicPendingQueue[:remaining]
		runtime.periodicPendingQueueHead = 0
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) clearPeriodicPendingLocked() {
	if runtime == nil {
		return
	}
	clear(runtime.periodicPendingQueue)
	runtime.periodicPendingQueue = nil
	runtime.periodicPendingQueueHead = 0
	clear(runtime.periodicPendingByTarget)
}
