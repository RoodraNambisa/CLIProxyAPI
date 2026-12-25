package executor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

type chatGPTWebAccountInfoTaskState struct {
	owner         <-chan struct{}
	storeRevision uint64
	snapshot      chatgptwebauth.AccountInfoRefreshTask
	ctx           context.Context
	cancel        context.CancelFunc
}

func (runtime *chatGPTWebAccountInfoRuntime) startTask(targets []chatgptwebauth.AccountInfoRefreshTarget, force bool) (*chatgptwebauth.AccountInfoRefreshTask, error) {
	return runtime.startTaskFor(context.Background(), 0, targets, force)
}

func (runtime *chatGPTWebAccountInfoRuntime) startTaskFor(owner context.Context, storeRevision uint64, targets []chatgptwebauth.AccountInfoRefreshTarget, force bool) (*chatgptwebauth.AccountInfoRefreshTask, error) {
	if runtime == nil || owner.Err() != nil {
		return nil, errors.New("chatgpt web account info is unavailable")
	}
	if len(targets) == 0 {
		return nil, errors.New("at least one auth name is required")
	}
	if len(targets) > chatgptwebauth.AccountInfoMaxTargets {
		return nil, fmt.Errorf("at most %d auth names are allowed", chatgptwebauth.AccountInfoMaxTargets)
	}

	runtime.mu.Lock()
	if runtime.closed {
		runtime.mu.Unlock()
		return nil, errors.New("chatgpt web account info is unavailable")
	}
	if !force && !runtime.cfg.AutomaticRefreshEnabled() {
		runtime.mu.Unlock()
		return nil, chatgptwebauth.ErrAccountInfoAutoRefreshDisabled
	}
	runtime.reserveTaskSpaceLocked()
	if len(runtime.tasks)+runtime.taskReservations >= chatGPTWebAccountInfoTaskMaxKept {
		runtime.mu.Unlock()
		return nil, fmt.Errorf(
			"%w: maximum %d tasks",
			chatgptwebauth.ErrAccountInfoTaskLimitReached,
			chatGPTWebAccountInfoTaskMaxKept,
		)
	}
	runtime.taskReservations++
	runtime.mu.Unlock()

	reservationHeld := true
	defer func() {
		if !reservationHeld {
			return
		}
		runtime.mu.Lock()
		runtime.taskReservations--
		runtime.mu.Unlock()
	}()

	resolvedTargets := make([]chatgptwebauth.AccountInfoRefreshTarget, len(targets))
	currentTargets := make([]bool, len(targets))
	manualLifecycleBypass := make([]bool, len(targets))
	for index, target := range targets {
		resolvedTargets[index], currentTargets[index] = runtime.resolveCurrentTarget(target)
		manualLifecycleBypass[index] = force &&
			currentTargets[index] &&
			runtime.targetRequiresManualLifecycleBypass(resolvedTargets[index])
	}
	now := runtime.currentTime()
	// A binding retires independently of the executor. Derive the worker
	// context directly from it so cancellation precedes asynchronous queue cleanup.
	parent := runtime.ctx
	if owner.Done() != nil {
		parent = owner
	}
	taskCtx, cancel := context.WithCancel(parent)
	task := &chatGPTWebAccountInfoTaskState{
		snapshot: chatgptwebauth.AccountInfoRefreshTask{
			ID:        uuid.NewString(),
			State:     chatgptwebauth.AccountInfoTaskQueued,
			Force:     force,
			CreatedAt: now,
			Total:     len(targets),
			Results:   make([]chatgptwebauth.AccountInfoRefreshResult, len(targets)),
		},
		owner:         owner.Done(),
		storeRevision: storeRevision,
		ctx:           taskCtx,
		cancel:        cancel,
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.closed || taskCtx.Err() != nil {
		runtime.taskReservations--
		reservationHeld = false
		cancel()
		return nil, errors.New("chatgpt web account info is unavailable")
	}
	if !force && !runtime.cfg.AutomaticRefreshEnabled() {
		runtime.taskReservations--
		reservationHeld = false
		cancel()
		return nil, chatgptwebauth.ErrAccountInfoAutoRefreshDisabled
	}
	runtime.taskReservations--
	reservationHeld = false
	runtime.tasks[task.snapshot.ID] = task
	if task.owner != nil {
		stop := context.AfterFunc(owner, func() { runtime.retireTask(task) })
		task.cancel = func() {
			stop()
			cancel()
		}
	}
	for index, target := range resolvedTargets {
		task.snapshot.Results[index] = chatgptwebauth.AccountInfoRefreshResult{
			Name:      target.Name,
			AuthIndex: target.AuthIndex,
			Status:    chatgptwebauth.AccountInfoResultQueued,
		}
		if !currentTargets[index] {
			task.snapshot.Results[index].Status = chatgptwebauth.AccountInfoResultFailed
			task.snapshot.Results[index].Error = "credential_unavailable"
			task.snapshot.Processed++
			task.snapshot.Failed++
			continue
		}
		work := chatGPTWebAccountInfoWork{
			target:                target,
			taskID:                task.snapshot.ID,
			index:                 index,
			force:                 force,
			manualLifecycleBypass: manualLifecycleBypass[index],
			attempt:               1,
		}
		if force {
			runtimeKey := chatGPTWebAccountInfoTargetKey(target)
			previous := runtime.states[runtimeKey]
			work.recoveryCycleReset = true
			work.previousRecoveryState = previous.RecoveryState
			work.previousRecoveryStop = previous.RecoveryStopReason
			work.previousAttempts = previous.RecoveryAttempts
			work.previousFailures = previous.ConsecutiveFailures
			if work.previousRecoveryState == "" && manualLifecycleBypass[index] {
				work.previousRecoveryState = chatgptwebauth.AccountInfoRecoveryReauthRequired
				work.previousRecoveryStop = "reauth_required"
			}
		}
		enqueued, current := runtime.enqueueForCurrentInstanceLocked(work)
		if enqueued {
			if force {
				runtime.resetRecoveryCycleLocked(target)
			}
			continue
		}
		task.snapshot.Results[index].Status = chatgptwebauth.AccountInfoResultFailed
		if current {
			task.snapshot.Results[index].Error = "refresh_queue_full"
		} else {
			task.snapshot.Results[index].Error = "credential_unavailable"
		}
		task.snapshot.Processed++
		task.snapshot.Failed++
	}
	runtime.finishTaskIfDoneLocked(task)
	snapshot := cloneChatGPTWebAccountInfoTask(&task.snapshot)
	return snapshot, nil
}

func (runtime *chatGPTWebAccountInfoRuntime) task(id string) (*chatgptwebauth.AccountInfoRefreshTask, bool) {
	return runtime.taskFor(nil, id, false)
}

func (runtime *chatGPTWebAccountInfoRuntime) cancelTask(id string) (*chatgptwebauth.AccountInfoRefreshTask, bool) {
	return runtime.taskFor(nil, id, true)
}

func (runtime *chatGPTWebAccountInfoRuntime) taskFor(owner <-chan struct{}, id string, cancel bool) (*chatgptwebauth.AccountInfoRefreshTask, bool) {
	if runtime == nil {
		return nil, false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	id = strings.TrimSpace(id)
	task := runtime.tasks[id]
	if task == nil || task.owner != owner {
		return nil, false
	}
	if task.expired(runtime.currentTime()) {
		if task.snapshot.CompletedAt != nil {
			delete(runtime.tasks, id)
		}
		return nil, false
	}
	if cancel && task.snapshot.CompletedAt == nil {
		runtime.cancelTaskLocked(task)
	}
	return cloneChatGPTWebAccountInfoTask(&task.snapshot), true
}

func (runtime *chatGPTWebAccountInfoRuntime) retireTask(task *chatGPTWebAccountInfoTaskState) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.closed || runtime.tasks[task.snapshot.ID] != task || task.snapshot.CompletedAt != nil {
		return
	}
	runtime.cancelTaskLocked(task)
}

func (runtime *chatGPTWebAccountInfoRuntime) cancelTaskLocked(task *chatGPTWebAccountInfoTaskState) {
	task.snapshot.State = chatgptwebauth.AccountInfoTaskCanceling
	if task.cancel != nil {
		task.cancel()
	}
	activeQueue := runtime.queuedWorkLocked()
	filtered := activeQueue[:0]
	for _, work := range activeQueue {
		if work.taskID != task.snapshot.ID {
			filtered = append(filtered, work)
			continue
		}
		runtime.restoreRecoveryCycleLocked(work)
		runtime.syncCanceledWorkRecoveryLocked(work)
		runtime.retainIndependentTriggerLocked(work)
		result := &task.snapshot.Results[work.index]
		if !accountInfoResultTerminal(result.Status) {
			result.Status = chatgptwebauth.AccountInfoResultCanceled
			result.Error = ""
			task.snapshot.Processed++
			task.snapshot.Canceled++
		}
		runtime.releaseWorkEpochLocked(work)
	}
	runtime.replaceQueuedWorkLocked(filtered)
	scheduledKeys := make([]string, 0)
	for key, entry := range runtime.delayed.byKey {
		if entry.work.taskID != task.snapshot.ID {
			continue
		}
		scheduledKeys = append(scheduledKeys, key)
	}
	for _, key := range scheduledKeys {
		entry := runtime.removeScheduleLocked(key)
		if entry == nil {
			continue
		}
		runtime.restoreRecoveryCycleLocked(entry.work)
		runtime.syncCanceledWorkRecoveryLocked(entry.work)
		runtime.retainIndependentTriggerLocked(entry.work)
		result := &task.snapshot.Results[entry.work.index]
		if !accountInfoResultTerminal(result.Status) {
			result.Status = chatgptwebauth.AccountInfoResultCanceled
			result.Error = ""
			task.snapshot.Processed++
			task.snapshot.Canceled++
		}
		runtime.releaseWorkEpochLocked(entry.work)
	}
	runtime.drainPendingTriggersLocked()
	runtime.drainPeriodicPendingLocked()
	runtime.finishTaskIfDoneLocked(task)
}

func (task *chatGPTWebAccountInfoTaskState) expired(now time.Time) bool {
	return channelClosed(task.owner) || (task.snapshot.CompletedAt != nil && now.Sub(*task.snapshot.CompletedAt) > chatGPTWebAccountInfoTaskRetention)
}

// Only admission can evict completed tasks to make room. Reading the last
// available slot must not evict a result from this or another binding.
func (runtime *chatGPTWebAccountInfoRuntime) reserveTaskSpaceLocked() {
	now := runtime.currentTime()
	for id, task := range runtime.tasks {
		if task == nil || task.snapshot.CompletedAt == nil {
			continue
		}
		if task.expired(now) {
			delete(runtime.tasks, id)
		}
	}
	for len(runtime.tasks)+runtime.taskReservations >= chatGPTWebAccountInfoTaskMaxKept {
		oldestID := ""
		var oldest time.Time
		for id, task := range runtime.tasks {
			if task == nil || task.snapshot.CompletedAt == nil {
				continue
			}
			if oldestID == "" || task.snapshot.CreatedAt.Before(oldest) {
				oldestID = id
				oldest = task.snapshot.CreatedAt
			}
		}
		if oldestID == "" {
			break
		}
		delete(runtime.tasks, oldestID)
	}
}

func cloneChatGPTWebAccountInfoTask(task *chatgptwebauth.AccountInfoRefreshTask) *chatgptwebauth.AccountInfoRefreshTask {
	if task == nil {
		return nil
	}
	cloned := *task
	cloned.Results = append([]chatgptwebauth.AccountInfoRefreshResult(nil), task.Results...)
	if task.StartedAt != nil {
		value := *task.StartedAt
		cloned.StartedAt = &value
	}
	if task.CompletedAt != nil {
		value := *task.CompletedAt
		cloned.CompletedAt = &value
	}
	return &cloned
}

func (runtime *chatGPTWebAccountInfoRuntime) taskCanceled(taskID string) bool {
	if taskID == "" {
		return false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	return runtime.taskCanceledLocked(taskID)
}

func (runtime *chatGPTWebAccountInfoRuntime) taskCanceledLocked(taskID string) bool {
	if taskID == "" {
		return false
	}
	task := runtime.tasks[taskID]
	return task == nil || task.snapshot.CompletedAt != nil || (task.ctx != nil && task.ctx.Err() != nil)
}

func (runtime *chatGPTWebAccountInfoRuntime) markTaskRunningLocked(work chatGPTWebAccountInfoWork) {
	if work.taskID == "" {
		return
	}
	task := runtime.tasks[work.taskID]
	if task == nil || work.index < 0 || work.index >= len(task.snapshot.Results) {
		return
	}
	if task.snapshot.StartedAt == nil {
		now := runtime.currentTime()
		task.snapshot.StartedAt = &now
		task.snapshot.State = chatgptwebauth.AccountInfoTaskRunning
	}
	result := &task.snapshot.Results[work.index]
	if result.Status == chatgptwebauth.AccountInfoResultQueued || result.Status == chatgptwebauth.AccountInfoResultRetrying {
		result.Status = chatgptwebauth.AccountInfoResultRunning
		result.Attempts = work.attempt
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) finishWorkLocked(work chatGPTWebAccountInfoWork, outcome chatGPTWebAccountInfoOutcome) {
	if runtime.closed {
		return
	}
	runtime.assignWorkSequenceLocked(&work)
	runtime.assignWorkEpochLocked(&work)
	if !runtime.workEpochCurrentLocked(work) {
		runtime.completeTaskWorkLocked(work, runtime.unavailableTargetOutcome(work.target))
		runtime.releaseWorkEpochLocked(work)
		return
	}
	if runtime.taskCanceledLocked(work.taskID) {
		outcome.status = chatgptwebauth.AccountInfoResultCanceled
		outcome.errorCode = ""
		outcome.retryable = false
		runtime.retainIndependentTriggerLocked(work)
	}
	if !runtime.cfg.AutomaticRefreshEnabled() && work.taskID == "" {
		outcome.retryable = false
		outcome.retryAt = time.Time{}
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	state := runtime.states[runtimeKey]
	if outcome.status == chatgptwebauth.AccountInfoResultCanceled && work.recoveryCycleReset {
		runtime.restoreRecoveryCycleLocked(work)
		state = runtime.states[runtimeKey]
	}
	now := runtime.currentTime()
	safeError := chatgptwebauth.SafeQuotaError(outcome.errorCode)
	if outcome.status != chatgptwebauth.AccountInfoResultCanceled && safeError != "" {
		state.LastError = safeError
		state.LastFailure = safeError
		state.LastFailureAt = now
		state.RecoveryAttempts = max(1, work.attempt)
		state.RecoveryMaxAttempts = runtime.maxAutomaticAttemptsLocked()
		state.ConsecutiveFailures++
		runtime.updateLastErrorLocked(work.sequence, safeError)
		runtime.lastFailure = safeError
		runtime.lastFailureAt = now
		if runtime.failureCounts == nil {
			runtime.failureCounts = make(map[string]uint64)
		}
		runtime.failureCounts[safeError]++
	} else if accountInfoResultSuccessful(outcome.status) {
		state.LastError = ""
		state.RecoveryState = chatgptwebauth.AccountInfoRecoveryIdle
		state.RecoveryAttempts = 0
		state.RecoveryMaxAttempts = runtime.maxAutomaticAttemptsLocked()
		state.RecoveryStopReason = ""
		state.LastSuccessAt = now
		state.ConsecutiveFailures = 0
		runtime.lastSuccessAt = now
	}
	runtime.states[runtimeKey] = state

	freshQuotaState := outcome.quotaStateKnown
	if outcome.quotaStateKnown {
		work.quotaStateKnown = true
		work.exhausted = outcome.exhausted
		work.quotaResetAt = outcome.quotaResetAt
	}
	if outcome.status == chatgptwebauth.AccountInfoResultPartial {
		work.partialApplied = true
	}
	if outcome.retryable && work.attempt <= runtime.automaticRetryLimitLocked() && outcome.status != chatgptwebauth.AccountInfoResultCanceled {
		state = runtime.states[runtimeKey]
		state.RecoveryState = chatgptwebauth.AccountInfoRecoveryAutoRetrying
		state.RecoveryStopReason = ""
		runtime.states[runtimeKey] = state
		next := outcome.retryAt
		if next.IsZero() {
			delay := runtime.retryDelay(work.attempt, work.target.AuthID)
			if retryAfter := clampChatGPTWebAccountInfoRetryAfter(outcome.retryAfter); retryAfter > delay {
				delay = retryAfter
			}
			next = runtime.currentTime().Add(delay)
		}
		work.attempt++
		work.schedule = runtime.retryScheduleKey(work)
		if runtime.scheduleLocked(work.schedule, next, work) {
			runtime.retryCount++
			runtime.setTaskRetryingLocked(work, outcome.errorCode)
			return
		}
		outcome.status = chatgptwebauth.AccountInfoResultFailed
		outcome.errorCode = "refresh_failed"
		safeError = "refresh_failed"
	}
	if outcome.status != chatgptwebauth.AccountInfoResultCanceled && safeError != "" {
		state = runtime.states[runtimeKey]
		state.LastError = safeError
		state.RecoveryState, state.RecoveryStopReason = accountInfoTerminalRecoveryState(safeError, outcome.retryable)
		if state.RecoveryState != chatgptwebauth.AccountInfoRecoveryIdle {
			runtime.deletePendingTriggerLocked(runtimeKey)
			runtime.deletePeriodicPendingLocked(runtimeKey)
		}
		runtime.states[runtimeKey] = state
	}
	if work.partialApplied && outcome.status == chatgptwebauth.AccountInfoResultFailed {
		outcome.status = chatgptwebauth.AccountInfoResultPartial
	}
	retainAutomaticRecovery := work.quotaResetAt.After(runtime.currentTime())
	if !outcome.quotaStateKnown && work.quotaStateKnown &&
		(!work.automatic || retainAutomaticRecovery) {
		outcome.quotaStateKnown = true
		outcome.exhausted = work.exhausted
		outcome.quotaResetAt = work.quotaResetAt
	}
	if freshQuotaState || outcome.quotaStateKnown {
		target, managed, exhausted, resetAt := runtime.currentQuotaScheduleStateLocked(work.target)
		if managed {
			work.target = target
			outcome.quotaStateKnown = freshQuotaState ||
				!work.automatic ||
				resetAt.After(runtime.currentTime())
			outcome.exhausted = exhausted
			outcome.quotaResetAt = resetAt
		}
	}
	if outcome.quotaStateKnown {
		if work.automatic && freshQuotaState && outcome.exhausted &&
			!outcome.quotaResetAt.After(runtime.currentTime()) {
			runtime.syncRecoveryScheduleForTargetLocked(work.target, false, time.Time{}, 0)
		} else {
			runtime.syncRecoveryScheduleForTargetLocked(
				work.target,
				outcome.exhausted,
				outcome.quotaResetAt,
				outcome.retryAfter,
			)
		}
	}

	if outcome.status == chatgptwebauth.AccountInfoResultFailed || outcome.status == chatgptwebauth.AccountInfoResultPartial {
		runtime.failedCount++
	}
	if outcome.status == chatgptwebauth.AccountInfoResultUpdated ||
		outcome.status == chatgptwebauth.AccountInfoResultUnchanged ||
		outcome.status == chatgptwebauth.AccountInfoResultPartial {
		runtime.refreshCount++
	}
	runtime.completeTaskWorkLocked(work, outcome)
	runtime.releaseWorkEpochLocked(work)
}

func (runtime *chatGPTWebAccountInfoRuntime) assignWorkSequenceLocked(work *chatGPTWebAccountInfoWork) {
	if work == nil || work.sequence != 0 {
		return
	}
	runtime.workSequence++
	work.sequence = runtime.workSequence
}

func (runtime *chatGPTWebAccountInfoRuntime) updateLastErrorLocked(sequence uint64, errorCode string) {
	if sequence < runtime.lastErrorSequence {
		return
	}
	if errorCode != "" {
		runtime.lastErrorSequence = sequence
		runtime.lastError = errorCode
	}
}

func accountInfoResultSuccessful(status string) bool {
	switch status {
	case chatgptwebauth.AccountInfoResultUpdated,
		chatgptwebauth.AccountInfoResultUnchanged,
		chatgptwebauth.AccountInfoResultFresh:
		return true
	default:
		return false
	}
}

func accountInfoTerminalRecoveryState(errorCode string, retryable bool) (string, string) {
	switch chatgptwebauth.SafeQuotaError(errorCode) {
	case "account_unverified", "interaction_required":
		return chatgptwebauth.AccountInfoRecoveryInteractionRequired, chatgptwebauth.SafeQuotaError(errorCode)
	case "relogin_pending":
		return chatgptwebauth.AccountInfoRecoveryReloginPending, "relogin_pending"
	case "reauth_required", "unauthorized":
		return chatgptwebauth.AccountInfoRecoveryReauthRequired, chatgptwebauth.SafeQuotaError(errorCode)
	case "canceled", "credential_unavailable":
		return chatgptwebauth.AccountInfoRecoveryIdle, ""
	default:
		if retryable {
			return chatgptwebauth.AccountInfoRecoveryManualRequired, "recovery_exhausted"
		}
		return chatgptwebauth.AccountInfoRecoveryManualRequired, chatgptwebauth.SafeQuotaError(errorCode)
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) retryScheduleKey(work chatGPTWebAccountInfoWork) string {
	if work.taskID != "" {
		return fmt.Sprintf("task:%s:%d", work.taskID, work.index)
	}
	return "retry:" + chatGPTWebAccountInfoTargetKey(work.target)
}

func (runtime *chatGPTWebAccountInfoRuntime) setTaskRetryingLocked(work chatGPTWebAccountInfoWork, errorCode string) {
	if work.taskID == "" {
		return
	}
	task := runtime.tasks[work.taskID]
	if task == nil || work.index < 0 || work.index >= len(task.snapshot.Results) {
		return
	}
	result := &task.snapshot.Results[work.index]
	result.Status = chatgptwebauth.AccountInfoResultRetrying
	result.Attempts = work.attempt - 1
	result.Error = chatgptwebauth.SafeQuotaError(errorCode)
}

func (runtime *chatGPTWebAccountInfoRuntime) completeTaskWorkLocked(work chatGPTWebAccountInfoWork, outcome chatGPTWebAccountInfoOutcome) {
	if work.taskID == "" {
		return
	}
	task := runtime.tasks[work.taskID]
	if task == nil || work.index < 0 || work.index >= len(task.snapshot.Results) {
		return
	}
	result := &task.snapshot.Results[work.index]
	if task.ctx != nil && task.ctx.Err() != nil {
		outcome.status = chatgptwebauth.AccountInfoResultCanceled
		outcome.errorCode = ""
	}
	if accountInfoResultTerminal(result.Status) {
		return
	}
	result.Status = outcome.status
	result.Attempts = work.attempt
	result.Error = chatgptwebauth.SafeQuotaError(outcome.errorCode)
	task.snapshot.Processed++
	switch outcome.status {
	case chatgptwebauth.AccountInfoResultUpdated, chatgptwebauth.AccountInfoResultUnchanged,
		chatgptwebauth.AccountInfoResultFresh:
		task.snapshot.Succeeded++
	case chatgptwebauth.AccountInfoResultPartial:
		task.snapshot.Succeeded++
		task.snapshot.Partial++
	case chatgptwebauth.AccountInfoResultCanceled:
		task.snapshot.Canceled++
	default:
		task.snapshot.Failed++
	}
	runtime.finishTaskIfDoneLocked(task)
}

func accountInfoResultTerminal(status string) bool {
	switch status {
	case chatgptwebauth.AccountInfoResultUpdated, chatgptwebauth.AccountInfoResultUnchanged,
		chatgptwebauth.AccountInfoResultFresh, chatgptwebauth.AccountInfoResultPartial,
		chatgptwebauth.AccountInfoResultFailed, chatgptwebauth.AccountInfoResultCanceled:
		return true
	default:
		return false
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) finishTaskIfDoneLocked(task *chatGPTWebAccountInfoTaskState) {
	if task == nil || task.snapshot.Processed < task.snapshot.Total || task.snapshot.CompletedAt != nil {
		return
	}
	now := runtime.currentTime()
	task.snapshot.CompletedAt = &now
	switch {
	case task.snapshot.Canceled == task.snapshot.Total:
		task.snapshot.State = chatgptwebauth.AccountInfoTaskCanceled
	case task.snapshot.Partial > 0 || task.snapshot.Failed > 0 || task.snapshot.Canceled > 0:
		task.snapshot.State = chatgptwebauth.AccountInfoTaskCompletedWithErrors
	default:
		task.snapshot.State = chatgptwebauth.AccountInfoTaskCompleted
	}
	if task.cancel != nil {
		task.cancel()
		task.cancel = nil
	}
	task.ctx = nil
}
