package executor

import (
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

type chatGPTWebAccountInfoWork struct {
	target                chatgptwebauth.AccountInfoRefreshTarget
	sequence              uint64
	epoch                 uint64
	epochRef              *chatGPTWebAccountInfoEpochRef
	taskID                string
	index                 int
	force                 bool
	manualLifecycleBypass bool
	recoveryCycleReset    bool
	previousRecoveryState string
	previousRecoveryStop  string
	previousAttempts      int
	previousFailures      int
	attempt               int
	schedule              string
	automatic             bool
	independentTrigger    chatGPTWebAccountInfoTriggerMode
	quotaStateKnown       bool
	exhausted             bool
	quotaResetAt          time.Time
	partialApplied        bool
	importOnly            bool
}

func (runtime *chatGPTWebAccountInfoRuntime) resizeWorkersLocked(target int) {
	if target < 1 {
		target = 1
	}
	if target > config.MaxChatGPTWebAccountInfoWorkers {
		target = config.MaxChatGPTWebAccountInfoWorkers
	}
	runtime.desiredWorkers = target
	if runtime.retiringWorkers == nil {
		runtime.retiringWorkers = make(map[int]struct{})
	}
	active := len(runtime.workers) - len(runtime.retiringWorkers)
	for active > target {
		highest := -1
		for id := range runtime.workers {
			if _, retiring := runtime.retiringWorkers[id]; retiring {
				continue
			}
			if id > highest {
				highest = id
			}
		}
		if highest < 0 {
			break
		}
		runtime.retiringWorkers[highest] = struct{}{}
		close(runtime.workers[highest])
		active--
	}
	for len(runtime.workers) < target {
		id := runtime.nextID
		runtime.nextID++
		stop := make(chan struct{})
		runtime.workers[id] = stop
		runtime.wg.Add(1)
		go runtime.worker(id, stop)
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) worker(id int, stop <-chan struct{}) {
	defer func() {
		runtime.mu.Lock()
		delete(runtime.workers, id)
		delete(runtime.retiringWorkers, id)
		if !runtime.closed {
			runtime.resizeWorkersLocked(runtime.desiredWorkers)
		}
		runtime.cond.Broadcast()
		runtime.mu.Unlock()
		runtime.wg.Done()
	}()
	for {
		runtime.mu.Lock()
		for !runtime.closed && runtime.queueLengthLocked() == 0 && !channelClosed(stop) {
			runtime.cond.Wait()
		}
		if runtime.closed || channelClosed(stop) {
			runtime.mu.Unlock()
			return
		}
		work, ok := runtime.dequeueLocked()
		if !ok {
			runtime.mu.Unlock()
			continue
		}
		if work.importOnly && !runtime.importRefreshEnabled {
			runtime.releaseWorkEpochLocked(work)
			runtime.cond.Broadcast()
			runtime.mu.Unlock()
			continue
		}
		runtime.beginAccountInfoWorkLocked(work)
		var call *chatGPTWebAccountInfoCall
		owner := false
		if !runtime.taskCanceledLocked(work.taskID) {
			call, owner = runtime.acquireOrCreateAccountInfoCallLocked(work)
		}
		startRegisteredCall := owner
		beforeExecution := runtime.beforeAccountInfoExecution
		runtime.mu.Unlock()

		if beforeExecution != nil {
			beforeExecution(work, call, owner)
		}
		var immediate *chatGPTWebAccountInfoOutcome
		if call == nil {
			call, owner, immediate = runtime.prepareAccountInfoExecution(work)
			startRegisteredCall = false
		}
		if immediate != nil {
			runtime.mu.Lock()
			runtime.completeAccountInfoWorkLocked(work, false, *immediate)
			runtime.mu.Unlock()
			continue
		}
		if startRegisteredCall {
			go runtime.runAccountInfoCall(call)
		}
		if !owner {
			runtime.mu.Lock()
			runtime.busy--
			runtime.waiting++
			runtime.wg.Add(1)
			runtime.mu.Unlock()
			go runtime.waitForSharedAccountInfoCall(work, call)
			continue
		}

		outcome := runtime.waitForAccountInfoCall(work, call, true)
		runtime.mu.Lock()
		runtime.completeAccountInfoWorkLocked(work, false, outcome)
		runtime.mu.Unlock()
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) beginAccountInfoWorkLocked(work chatGPTWebAccountInfoWork) {
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	runtime.busy++
	runtime.inflight[runtimeKey]++
	if work.taskID != "" {
		if runtime.inflightTask == nil {
			runtime.inflightTask = make(map[string]int)
		}
		runtime.inflightTask[runtimeKey]++
	}
	if work.force {
		runtime.inflightForce[runtimeKey]++
	}
	if chatGPTWebAccountInfoRecoveryWorkMatches(work, work.target, work.quotaResetAt) {
		if runtime.inflightRecovery == nil {
			runtime.inflightRecovery = make(map[string]time.Time)
		}
		runtime.inflightRecovery[runtimeKey] = work.quotaResetAt
	}
	state := runtime.states[runtimeKey]
	state.Refreshing = true
	runtime.states[runtimeKey] = state
	runtime.refreshNextScheduleStateForTargetLocked(work.target)
	runtime.markTaskRunningLocked(work)
}

func (runtime *chatGPTWebAccountInfoRuntime) completeAccountInfoWorkLocked(
	work chatGPTWebAccountInfoWork,
	waiting bool,
	outcome chatGPTWebAccountInfoOutcome,
) {
	if waiting {
		if runtime.waiting > 0 {
			runtime.waiting--
		}
	} else if runtime.busy > 0 {
		runtime.busy--
	}
	runtime.clearInflightRecoveryLocked(work)
	if !runtime.workEpochCurrentLocked(work) {
		runtime.finishWorkLocked(work, outcome)
		runtime.drainPendingTriggersLocked()
		runtime.drainPeriodicPendingLocked()
		runtime.cond.Broadcast()
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	runtime.inflight[runtimeKey]--
	if work.taskID != "" {
		runtime.inflightTask[runtimeKey]--
		if runtime.inflightTask[runtimeKey] <= 0 {
			delete(runtime.inflightTask, runtimeKey)
		}
	}
	if work.force {
		runtime.inflightForce[runtimeKey]--
		if runtime.inflightForce[runtimeKey] <= 0 {
			delete(runtime.inflightForce, runtimeKey)
		}
	}
	if runtime.inflight[runtimeKey] <= 0 {
		delete(runtime.inflight, runtimeKey)
		if runtime.workEpochCurrentLocked(work) {
			state := runtime.states[runtimeKey]
			state.Refreshing = false
			runtime.states[runtimeKey] = state
		}
	}
	pendingMode := runtime.pendingTriggers[runtimeKey]
	if accountInfoWorkSatisfiesTrigger(work, pendingMode) {
		if work.taskID != "" && pendingMode > work.independentTrigger {
			work.independentTrigger = pendingMode
		}
		runtime.deletePendingTriggerLocked(runtimeKey)
	}
	runtime.finishWorkLocked(work, outcome)
	runtime.enqueuePendingTriggerForTargetLocked(work.target)
	runtime.drainPeriodicPendingLocked()
	runtime.cond.Broadcast()
}

func (runtime *chatGPTWebAccountInfoRuntime) waitForSharedAccountInfoCall(
	work chatGPTWebAccountInfoWork,
	call *chatGPTWebAccountInfoCall,
) {
	defer runtime.wg.Done()
	outcome := runtime.waitForAccountInfoCall(work, call, false)
	runtime.mu.Lock()
	runtime.completeAccountInfoWorkLocked(work, true, outcome)
	runtime.mu.Unlock()
}

func channelClosed(channel <-chan struct{}) bool {
	select {
	case <-channel:
		return true
	default:
		return false
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) queueLengthLocked() int {
	if runtime == nil || runtime.queuedCount <= 0 {
		return 0
	}
	return runtime.queuedCount
}

func (runtime *chatGPTWebAccountInfoRuntime) enqueueLocked(work chatGPTWebAccountInfoWork) bool {
	enqueued, _ := runtime.enqueueForCurrentInstanceLocked(work)
	return enqueued
}

func (runtime *chatGPTWebAccountInfoRuntime) enqueueForCurrentInstanceLocked(
	work chatGPTWebAccountInfoWork,
) (bool, bool) {
	if runtime.closed {
		return false, true
	}
	if !runtime.prepareWorkTargetForCommitLocked(&work) {
		return false, false
	}
	acquiredEpoch := work.epochRef == nil
	runtime.assignWorkEpochLocked(&work)
	if !runtime.workEpochCurrentLocked(work) {
		if acquiredEpoch {
			runtime.releaseWorkEpochLocked(work)
		}
		return false, false
	}
	if !runtime.hasAccountInfoCapacityLocked() {
		if acquiredEpoch {
			runtime.releaseWorkEpochLocked(work)
		}
		return false, true
	}
	runtime.deletePeriodicPendingLocked(chatGPTWebAccountInfoTargetKey(work.target))
	runtime.queue = append(runtime.queue, work)
	runtime.queuedCount++
	runtime.addQueuedTargetLocked(work, len(runtime.queue)-1)
	runtime.cond.Signal()
	return true, true
}

func (runtime *chatGPTWebAccountInfoRuntime) queuedWorkLocked() []chatGPTWebAccountInfoWork {
	if runtime == nil || runtime.queueHead >= len(runtime.queue) {
		return nil
	}
	return runtime.queue[runtime.queueHead:]
}

func (runtime *chatGPTWebAccountInfoRuntime) dequeueLocked() (chatGPTWebAccountInfoWork, bool) {
	for runtime.queueHead < len(runtime.queue) {
		work := runtime.queue[runtime.queueHead]
		removedIndex := runtime.queueHead
		runtime.queue[runtime.queueHead] = chatGPTWebAccountInfoWork{}
		runtime.queueHead++
		if chatGPTWebAccountInfoTargetKey(work.target) == "" {
			continue
		}
		runtime.assignWorkSequenceLocked(&work)
		runtime.removeQueuedTargetLocked(work, removedIndex)
		if runtime.queuedCount > 0 {
			runtime.queuedCount--
		}
		if runtime.queueHead == len(runtime.queue) {
			runtime.queue = nil
			runtime.queueHead = 0
		} else if runtime.queueHead >= 1024 && runtime.queueHead*2 >= len(runtime.queue) {
			remaining := copy(runtime.queue, runtime.queue[runtime.queueHead:])
			clear(runtime.queue[remaining:])
			runtime.queue = runtime.queue[:remaining]
			runtime.queueHead = 0
			runtime.rebuildQueuedTargetsLocked()
		}
		return work, true
	}
	runtime.queue = nil
	runtime.queueHead = 0
	runtime.queuedCount = 0
	clear(runtime.queuedByTarget)
	clear(runtime.queuedIndicesByTarget)
	return chatGPTWebAccountInfoWork{}, false
}

func (runtime *chatGPTWebAccountInfoRuntime) replaceQueuedWorkLocked(
	work []chatGPTWebAccountInfoWork,
) {
	active := runtime.queuedWorkLocked()
	if len(work) == 0 {
		clear(active)
		runtime.queue = nil
		runtime.queueHead = 0
		runtime.queuedCount = 0
		clear(runtime.queuedByTarget)
		clear(runtime.queuedIndicesByTarget)
		runtime.pruneCompletedAccountInfoCallsLocked()
		return
	}
	clear(active[len(work):])
	runtime.queue = work
	runtime.queueHead = 0
	runtime.rebuildQueuedTargetsLocked()
	runtime.pruneCompletedAccountInfoCallsLocked()
}

func (runtime *chatGPTWebAccountInfoRuntime) addQueuedTargetLocked(work chatGPTWebAccountInfoWork, index int) {
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	if runtimeKey == "" {
		return
	}
	if runtime.queuedByTarget == nil {
		runtime.queuedByTarget = make(map[string]int)
	}
	if runtime.queuedIndicesByTarget == nil {
		runtime.queuedIndicesByTarget = make(map[string]map[int]struct{})
	}
	indices := runtime.queuedIndicesByTarget[runtimeKey]
	if indices == nil {
		indices = make(map[int]struct{})
		runtime.queuedIndicesByTarget[runtimeKey] = indices
	}
	indices[index] = struct{}{}
	runtime.queuedByTarget[runtimeKey]++
}

func (runtime *chatGPTWebAccountInfoRuntime) removeQueuedTargetLocked(work chatGPTWebAccountInfoWork, removedIndex int) {
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	if runtimeKey == "" || runtime.queuedByTarget == nil {
		return
	}
	count := runtime.queuedByTarget[runtimeKey]
	if indices := runtime.queuedIndicesByTarget[runtimeKey]; indices != nil {
		delete(indices, removedIndex)
		if len(indices) == 0 {
			delete(runtime.queuedIndicesByTarget, runtimeKey)
		}
	}
	if count <= 1 {
		delete(runtime.queuedByTarget, runtimeKey)
		return
	}
	runtime.queuedByTarget[runtimeKey] = count - 1
}

func (runtime *chatGPTWebAccountInfoRuntime) rebuildQueuedTargetsLocked() {
	if runtime.queuedByTarget == nil {
		runtime.queuedByTarget = make(map[string]int)
	} else {
		clear(runtime.queuedByTarget)
	}
	if runtime.queuedIndicesByTarget == nil {
		runtime.queuedIndicesByTarget = make(map[string]map[int]struct{})
	} else {
		clear(runtime.queuedIndicesByTarget)
	}
	runtime.queuedCount = 0
	for index := runtime.queueHead; index < len(runtime.queue); index++ {
		if chatGPTWebAccountInfoTargetKey(runtime.queue[index].target) == "" {
			continue
		}
		runtime.addQueuedTargetLocked(runtime.queue[index], index)
		runtime.queuedCount++
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) targetQueuedLocked(runtimeKey string) bool {
	if runtime.queuedByTarget == nil && runtime.queueLengthLocked() > 0 {
		runtime.rebuildQueuedTargetsLocked()
	}
	return runtime.queuedByTarget[runtimeKey] > 0
}

func (runtime *chatGPTWebAccountInfoRuntime) queuedWorkForTargetLocked(runtimeKey string) *chatGPTWebAccountInfoWork {
	runtimeKey = strings.TrimSpace(runtimeKey)
	if runtimeKey == "" {
		return nil
	}
	if (runtime.queuedByTarget == nil || runtime.queuedIndicesByTarget == nil) && runtime.queueLengthLocked() > 0 {
		runtime.rebuildQueuedTargetsLocked()
	}
	indices := runtime.queuedIndicesByTarget[runtimeKey]
	index := -1
	for candidate := range indices {
		if candidate >= runtime.queueHead && candidate < len(runtime.queue) &&
			(index < 0 || candidate < index) {
			index = candidate
		}
	}
	if index < 0 || chatGPTWebAccountInfoTargetKey(runtime.queue[index].target) != runtimeKey {
		return nil
	}
	return &runtime.queue[index]
}

func (runtime *chatGPTWebAccountInfoRuntime) accountInfoCapacityLocked() int {
	capacity := runtime.cfg.RefreshQueueSize + runtime.cfg.RefreshWorkers
	if capacity < 1 {
		return 1
	}
	return capacity
}

func (runtime *chatGPTWebAccountInfoRuntime) accountInfoWorkCountLocked() int {
	return runtime.busy + runtime.waiting + runtime.queueLengthLocked()
}

func (runtime *chatGPTWebAccountInfoRuntime) hasAccountInfoCapacityLocked() bool {
	return runtime.accountInfoWorkCountLocked() < runtime.accountInfoCapacityLocked()
}
