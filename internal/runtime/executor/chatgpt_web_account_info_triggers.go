package executor

import (
	"container/heap"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

type chatGPTWebAccountInfoTriggerMode uint8

const (
	chatGPTWebAccountInfoTriggerNone chatGPTWebAccountInfoTriggerMode = iota
	chatGPTWebAccountInfoTriggerDefault
	chatGPTWebAccountInfoTriggerAutomaticRecheck
	chatGPTWebAccountInfoTriggerForce
)

func (mode chatGPTWebAccountInfoTriggerMode) forced() bool {
	return mode == chatGPTWebAccountInfoTriggerAutomaticRecheck ||
		mode == chatGPTWebAccountInfoTriggerForce
}

func accountInfoWorkSatisfiesTrigger(
	work chatGPTWebAccountInfoWork,
	mode chatGPTWebAccountInfoTriggerMode,
) bool {
	if mode == chatGPTWebAccountInfoTriggerNone {
		return false
	}
	return !mode.forced() || work.force
}

func (runtime *chatGPTWebAccountInfoRuntime) trigger(authID string, force bool) bool {
	accepted, _ := runtime.triggerDetailed(authID, force)
	return accepted
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerDetailed(authID string, force bool) (accepted bool, reused bool) {
	mode := chatGPTWebAccountInfoTriggerDefault
	if force {
		mode = chatGPTWebAccountInfoTriggerForce
	}
	return runtime.triggerWithModeDetailed(authID, mode)
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerImportDetailed(authID string) (accepted bool, reused bool) {
	if runtime == nil || strings.TrimSpace(authID) == "" {
		return false, false
	}
	target, current := runtime.resolveCurrentTarget(chatgptwebauth.AccountInfoRefreshTarget{
		Name:   strings.TrimSpace(authID),
		AuthID: strings.TrimSpace(authID),
	})
	if !current {
		return false, false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if !runtime.cfg.AutomaticRefreshEnabled() || !runtime.importRefreshEnabled {
		return false, false
	}
	target, current = runtime.resolveCurrentTargetLocked(target)
	if !current {
		return false, false
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if runtime.automaticRecoveryBlockedLocked(runtimeKey) {
		return false, false
	}
	if runtime.targetHasRefreshWorkLocked(runtimeKey) {
		return true, true
	}
	work := chatGPTWebAccountInfoWork{
		target:     target,
		attempt:    1,
		automatic:  true,
		importOnly: true,
	}
	enqueued, _ := runtime.enqueueForCurrentInstanceLocked(work)
	return enqueued, false
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerAutomaticRecheck(authID string) bool {
	return runtime.triggerWithMode(authID, chatGPTWebAccountInfoTriggerAutomaticRecheck)
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerImageQuotaEvidenceRecheck(authID string) bool {
	return runtime.triggerImageQuotaEvidenceRecheckForInstance(authID, "")
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerImageQuotaEvidenceRecheckForInstance(
	authID string,
	authInstanceID string,
) bool {
	if runtime == nil || strings.TrimSpace(authID) == "" {
		return false
	}
	target, current := runtime.resolveCurrentTarget(chatgptwebauth.AccountInfoRefreshTarget{
		Name:           strings.TrimSpace(authID),
		AuthID:         strings.TrimSpace(authID),
		AuthInstanceID: strings.TrimSpace(authInstanceID),
	})
	if !current {
		return false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if !runtime.cfg.AutomaticRefreshEnabled() {
		return false
	}
	target, current = runtime.resolveCurrentTargetLocked(target)
	if !current {
		return false
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if runtime.automaticRecoveryBlockedLocked(runtimeKey) {
		return false
	}
	if runtime.inflight[runtimeKey] > 0 {
		return true
	}
	return runtime.triggerTargetLocked(target, chatGPTWebAccountInfoTriggerForce)
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerAmbiguousImageRecheck(authID string) bool {
	if runtime == nil || strings.TrimSpace(authID) == "" {
		return false
	}
	target, current := runtime.resolveCurrentTarget(chatgptwebauth.AccountInfoRefreshTarget{
		Name:   strings.TrimSpace(authID),
		AuthID: strings.TrimSpace(authID),
	})
	if !current {
		return false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	target, current = runtime.resolveCurrentTargetLocked(target)
	if !current {
		return false
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	now := runtime.currentTime()
	if next := runtime.ambiguousImageRecheckAfter[runtimeKey]; next.After(now) {
		return false
	}
	if !runtime.triggerTargetLocked(target, chatGPTWebAccountInfoTriggerAutomaticRecheck) {
		return false
	}
	if runtime.ambiguousImageRecheckAfter == nil {
		runtime.ambiguousImageRecheckAfter = make(map[string]time.Time)
	}
	runtime.ambiguousImageRecheckAfter[runtimeKey] = now.Add(chatGPTWebAmbiguousImageRecheckCooldown)
	return true
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerWithMode(
	authID string,
	mode chatGPTWebAccountInfoTriggerMode,
) bool {
	accepted, _ := runtime.triggerWithModeDetailed(authID, mode)
	return accepted
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerWithModeDetailed(
	authID string,
	mode chatGPTWebAccountInfoTriggerMode,
) (accepted bool, reused bool) {
	if runtime == nil || strings.TrimSpace(authID) == "" {
		return false, false
	}
	target, current := runtime.resolveCurrentTarget(chatgptwebauth.AccountInfoRefreshTarget{
		Name:   strings.TrimSpace(authID),
		AuthID: strings.TrimSpace(authID),
	})
	if !current {
		return false, false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	target, current = runtime.resolveCurrentTargetLocked(target)
	if !current {
		return false, false
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	reused = runtime.targetHasRefreshWorkLocked(runtimeKey)
	return runtime.triggerTargetLocked(target, mode), reused
}

func (runtime *chatGPTWebAccountInfoRuntime) targetHasRefreshWorkLocked(runtimeKey string) bool {
	runtimeKey = strings.TrimSpace(runtimeKey)
	if runtimeKey == "" {
		return false
	}
	if runtime.inflight[runtimeKey] > 0 || runtime.pendingTriggers[runtimeKey] != chatGPTWebAccountInfoTriggerNone ||
		runtime.periodicTargetPendingLocked(runtimeKey) || runtime.targetQueuedLocked(runtimeKey) ||
		len(runtime.scheduledByTarget[runtimeKey]) > 0 {
		return true
	}
	return runtime.calls[runtimeKey] != nil
}

func (runtime *chatGPTWebAccountInfoRuntime) triggerTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
	mode chatGPTWebAccountInfoTriggerMode,
) bool {
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if mode != chatGPTWebAccountInfoTriggerForce && runtime.automaticRecoveryBlockedLocked(runtimeKey) {
		runtime.deletePendingTriggerLocked(runtimeKey)
		runtime.deletePeriodicPendingLocked(runtimeKey)
		return false
	}
	if mode != chatGPTWebAccountInfoTriggerForce && !runtime.cfg.AutomaticRefreshEnabled() {
		runtime.deletePendingTriggerLocked(runtimeKey)
		return false
	}
	if runtime.periodicTargetPendingLocked(runtimeKey) {
		runtime.deletePeriodicPendingLocked(runtimeKey)
		runtime.setPendingTriggerLocked(runtimeKey, mode)
		runtime.drainPendingTriggersLocked()
		return true
	}
	if runtime.pendingTriggers == nil {
		runtime.pendingTriggers = make(map[string]chatGPTWebAccountInfoTriggerMode)
	}
	if runtime.inflightForce == nil {
		runtime.inflightForce = make(map[string]int)
	}
	if runtime.inflightTask == nil {
		runtime.inflightTask = make(map[string]int)
	}
	if runtime.inflight[runtimeKey] > 0 {
		needsPending := runtime.inflightTask[runtimeKey] > 0 ||
			(mode.forced() && runtime.inflightForce[runtimeKey] == 0)
		if needsPending {
			runtime.setPendingTriggerLocked(runtimeKey, mode)
		}
		return true
	}
	if work := runtime.queuedWorkForTargetLocked(runtimeKey); work != nil {
		work.importOnly = false
		runtime.trackIndependentTriggerLocked(work, mode)
		work.force = work.force || mode.forced()
		return true
	}
	now := runtime.currentTime()
	if runtime.handleScheduledTriggerLocked(target, mode, now) {
		return true
	}
	work := chatGPTWebAccountInfoWork{
		target:    target,
		force:     mode.forced(),
		attempt:   1,
		automatic: true,
	}
	enqueued, _ := runtime.enqueueForCurrentInstanceLocked(work)
	if enqueued {
		return true
	}
	return false
}

func (runtime *chatGPTWebAccountInfoRuntime) handleScheduledTriggerLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
	mode chatGPTWebAccountInfoTriggerMode,
	now time.Time,
) bool {
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	scheduledForTarget := runtime.scheduledByTarget[runtimeKey]
	if mode == chatGPTWebAccountInfoTriggerAutomaticRecheck {
		if retry := runtime.scheduled["retry:"+runtimeKey]; retry != nil &&
			chatGPTWebAccountInfoTargetKey(retry.work.target) == runtimeKey {
			retry.work.importOnly = false
			retry.work.force = true
			runtime.refreshNextScheduleStateForTargetLocked(target)
			return true
		}
		for _, scheduled := range scheduledForTarget {
			if scheduled != nil && scheduled.work.taskID != "" {
				scheduled.work.importOnly = false
				runtime.trackIndependentTriggerLocked(&scheduled.work, mode)
				scheduled.work.force = true
				runtime.refreshNextScheduleStateForTargetLocked(target)
				return true
			}
		}
		for _, key := range []string{"recovery:" + runtimeKey, "force:" + runtimeKey} {
			if scheduled := runtime.scheduled[key]; scheduled != nil &&
				chatGPTWebAccountInfoTargetKey(scheduled.work.target) == runtimeKey {
				scheduled.work.importOnly = false
				runtime.promoteAccountInfoScheduleLocked(scheduled, target, now)
				return true
			}
		}
	}
	for _, scheduled := range scheduledForTarget {
		if scheduled != nil {
			scheduled.work.importOnly = false
			runtime.trackIndependentTriggerLocked(&scheduled.work, mode)
			if mode.forced() && mode != chatGPTWebAccountInfoTriggerAutomaticRecheck {
				runtime.promoteAccountInfoScheduleLocked(scheduled, target, now)
			} else {
				runtime.refreshNextScheduleStateForTargetLocked(target)
			}
			return true
		}
	}
	return false
}

func (runtime *chatGPTWebAccountInfoRuntime) trackIndependentTriggerLocked(
	work *chatGPTWebAccountInfoWork,
	mode chatGPTWebAccountInfoTriggerMode,
) {
	if work == nil || work.taskID == "" || mode <= work.independentTrigger {
		return
	}
	work.independentTrigger = mode
}

func (runtime *chatGPTWebAccountInfoRuntime) retainIndependentTriggerLocked(
	work chatGPTWebAccountInfoWork,
) {
	mode := work.independentTrigger
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	if mode == chatGPTWebAccountInfoTriggerNone || runtimeKey == "" {
		return
	}
	if mode != chatGPTWebAccountInfoTriggerForce && !runtime.cfg.AutomaticRefreshEnabled() {
		runtime.deletePendingTriggerLocked(runtimeKey)
		return
	}
	runtime.setPendingTriggerLocked(runtimeKey, mode)
}

func (runtime *chatGPTWebAccountInfoRuntime) promoteAccountInfoScheduleLocked(
	scheduled *chatGPTWebAccountInfoSchedule,
	target chatgptwebauth.AccountInfoRefreshTarget,
	now time.Time,
) {
	scheduled.work.force = true
	scheduled.due = now
	runtime.schedule++
	scheduled.seq = runtime.schedule
	heap.Fix(&runtime.schedules, scheduled.index)
	runtime.refreshNextScheduleStateForTargetLocked(target)
	runtime.signalScheduler()
}

func (runtime *chatGPTWebAccountInfoRuntime) enqueuePendingTriggerLocked(authID string) {
	target := chatgptwebauth.AccountInfoRefreshTarget{Name: authID, AuthID: authID}
	target = runtime.bindCurrentTargetLocked(target)
	runtime.enqueuePendingTriggerForTargetLocked(target)
}

func (runtime *chatGPTWebAccountInfoRuntime) enqueuePendingTriggerForTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) {
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	runtime.markPendingTriggerReadyLocked(runtimeKey)
	runtime.drainPendingTriggersLocked()
}

func (runtime *chatGPTWebAccountInfoRuntime) drainPendingTriggersLocked() {
	for runtime.pendingTriggerQueueHead < len(runtime.pendingTriggerQueue) {
		runtimeKey := runtime.pendingTriggerQueue[runtime.pendingTriggerQueueHead]
		mode := runtime.pendingTriggers[runtimeKey]
		if runtimeKey == "" || mode == chatGPTWebAccountInfoTriggerNone {
			runtime.advancePendingTriggerQueueLocked()
			continue
		}
		if runtime.inflight[runtimeKey] > 0 {
			runtime.advancePendingTriggerQueueLocked()
			continue
		}
		authID, authInstanceID, _ := strings.Cut(runtimeKey, "\x00")
		target, current := runtime.resolveCurrentTargetLocked(chatgptwebauth.AccountInfoRefreshTarget{
			Name:           authID,
			AuthID:         authID,
			AuthInstanceID: authInstanceID,
		})
		if !current {
			runtime.deletePendingTriggerLocked(runtimeKey)
			runtime.advancePendingTriggerQueueLocked()
			continue
		}
		if runtime.triggerTargetLocked(target, mode) {
			runtime.deletePendingTriggerLocked(runtimeKey)
			runtime.advancePendingTriggerQueueLocked()
			continue
		}
		if runtime.pendingTriggers[runtimeKey] == chatGPTWebAccountInfoTriggerNone {
			runtime.advancePendingTriggerQueueLocked()
			continue
		}
		break
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) setPendingTriggerLocked(
	runtimeKey string,
	mode chatGPTWebAccountInfoTriggerMode,
) {
	runtimeKey = strings.TrimSpace(runtimeKey)
	if runtimeKey == "" || mode == chatGPTWebAccountInfoTriggerNone {
		return
	}
	if runtime.pendingTriggers == nil {
		runtime.pendingTriggers = make(map[string]chatGPTWebAccountInfoTriggerMode)
	}
	if mode > runtime.pendingTriggers[runtimeKey] {
		runtime.pendingTriggers[runtimeKey] = mode
	}
	runtime.markPendingTriggerReadyLocked(runtimeKey)
}

func (runtime *chatGPTWebAccountInfoRuntime) deletePendingTriggerLocked(runtimeKey string) {
	if runtime == nil || runtimeKey == "" {
		return
	}
	delete(runtime.pendingTriggers, runtimeKey)
}

func (runtime *chatGPTWebAccountInfoRuntime) markPendingTriggerReadyLocked(runtimeKey string) {
	if runtime == nil || runtimeKey == "" ||
		runtime.pendingTriggers[runtimeKey] == chatGPTWebAccountInfoTriggerNone ||
		runtime.inflight[runtimeKey] > 0 {
		return
	}
	if runtime.pendingTriggerQueued == nil {
		runtime.pendingTriggerQueued = make(map[string]struct{})
	}
	if _, exists := runtime.pendingTriggerQueued[runtimeKey]; exists {
		return
	}
	runtime.pendingTriggerQueued[runtimeKey] = struct{}{}
	runtime.pendingTriggerQueue = append(runtime.pendingTriggerQueue, runtimeKey)
}

func (runtime *chatGPTWebAccountInfoRuntime) advancePendingTriggerQueueLocked() {
	if runtime == nil || runtime.pendingTriggerQueueHead >= len(runtime.pendingTriggerQueue) {
		return
	}
	runtimeKey := runtime.pendingTriggerQueue[runtime.pendingTriggerQueueHead]
	delete(runtime.pendingTriggerQueued, runtimeKey)
	runtime.pendingTriggerQueue[runtime.pendingTriggerQueueHead] = ""
	runtime.pendingTriggerQueueHead++
	if runtime.pendingTriggerQueueHead == len(runtime.pendingTriggerQueue) {
		runtime.pendingTriggerQueue = nil
		runtime.pendingTriggerQueueHead = 0
		return
	}
	if runtime.pendingTriggerQueueHead >= 1024 &&
		runtime.pendingTriggerQueueHead*2 >= len(runtime.pendingTriggerQueue) {
		remaining := copy(
			runtime.pendingTriggerQueue,
			runtime.pendingTriggerQueue[runtime.pendingTriggerQueueHead:],
		)
		clear(runtime.pendingTriggerQueue[remaining:])
		runtime.pendingTriggerQueue = runtime.pendingTriggerQueue[:remaining]
		runtime.pendingTriggerQueueHead = 0
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) clearPendingTriggersLocked() {
	if runtime == nil {
		return
	}
	clear(runtime.pendingTriggers)
	clear(runtime.pendingTriggerQueue)
	runtime.pendingTriggerQueue = nil
	runtime.pendingTriggerQueueHead = 0
	clear(runtime.pendingTriggerQueued)
}
