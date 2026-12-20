package executor

import (
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type chatGPTWebAccountInfoEpochRef struct {
	released bool
}

func chatGPTWebAccountInfoAuthInstanceKey(authID, authInstanceID string) string {
	authID = strings.TrimSpace(authID)
	authInstanceID = strings.TrimSpace(authInstanceID)
	if authInstanceID == "" {
		return authID
	}
	return authID + "\x00" + authInstanceID
}

func chatGPTWebAccountInfoTargetKey(target chatgptwebauth.AccountInfoRefreshTarget) string {
	return chatGPTWebAccountInfoAuthInstanceKey(target.AuthID, target.AuthInstanceID)
}

func (runtime *chatGPTWebAccountInfoRuntime) resolveCurrentTarget(
	target chatgptwebauth.AccountInfoRefreshTarget,
) (chatgptwebauth.AccountInfoRefreshTarget, bool) {
	target.AuthID = strings.TrimSpace(target.AuthID)
	target.AuthInstanceID = strings.TrimSpace(target.AuthInstanceID)
	if target.AuthID == "" {
		return target, false
	}
	if runtime == nil || runtime.executor == nil || runtime.executor.manager == nil {
		return target, true
	}
	auth, ok := runtime.executor.manager.GetByID(target.AuthID)
	if !ok || auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return target, false
	}
	currentInstanceID := strings.TrimSpace(auth.RuntimeInstanceID())
	if target.AuthInstanceID != "" && target.AuthInstanceID != currentInstanceID {
		return target, false
	}
	target.AuthInstanceID = currentInstanceID
	return target, true
}

func (runtime *chatGPTWebAccountInfoRuntime) targetRequiresManualLifecycleBypass(
	target chatgptwebauth.AccountInfoRefreshTarget,
) bool {
	if runtime == nil || runtime.executor == nil || runtime.executor.manager == nil {
		return false
	}
	auth, ok := runtime.executor.manager.GetByID(strings.TrimSpace(target.AuthID))
	if !ok || auth == nil {
		return false
	}
	switch auth.LifecycleState() {
	case cliproxyauth.LifecycleStateReauthRequired, cliproxyauth.LifecycleStateInteractionRequired:
	default:
		return false
	}
	instanceID := strings.TrimSpace(target.AuthInstanceID)
	return instanceID == "" || instanceID == strings.TrimSpace(auth.RuntimeInstanceID())
}

func (runtime *chatGPTWebAccountInfoRuntime) unavailableTargetOutcome(target chatgptwebauth.AccountInfoRefreshTarget) chatGPTWebAccountInfoOutcome {
	outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultFailed, errorCode: "credential_unavailable"}
	if runtime == nil || runtime.executor == nil || runtime.executor.manager == nil || target.AuthInstanceID == "" {
		return outcome
	}
	auth, ok := runtime.executor.manager.GetByID(target.AuthID)
	if ok && auth != nil && auth.RuntimeInstanceID() == target.AuthInstanceID &&
		strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) &&
		!auth.Disabled && auth.Status != cliproxyauth.StatusDisabled &&
		auth.LifecycleState() == cliproxyauth.LifecycleStateReloginPending {
		// Lifecycle cleanup invalidates work epochs even when the credential
		// still exists. Do not confuse that with replacement by a new instance.
		outcome.errorCode = "relogin_pending"
	}
	return outcome
}

func (runtime *chatGPTWebAccountInfoRuntime) bindCurrentTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) chatgptwebauth.AccountInfoRefreshTarget {
	target.AuthID = strings.TrimSpace(target.AuthID)
	target.AuthInstanceID = strings.TrimSpace(target.AuthInstanceID)
	if target.AuthID == "" {
		return target
	}
	if runtime.authInstances == nil {
		runtime.authInstances = make(map[string]string)
	}
	if target.AuthInstanceID == "" {
		target.AuthInstanceID = runtime.authInstances[target.AuthID]
		runtime.trackRuntimeTargetLocked(target)
		return target
	}
	runtime.authInstances[target.AuthID] = target.AuthInstanceID
	runtime.trackRuntimeTargetLocked(target)
	return target
}

func (runtime *chatGPTWebAccountInfoRuntime) trackRuntimeTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) {
	if runtime == nil {
		return
	}
	authID := strings.TrimSpace(target.AuthID)
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if authID == "" || runtimeKey == "" {
		return
	}
	if runtime.runtimeKeysByAuth == nil {
		runtime.runtimeKeysByAuth = make(map[string]map[string]struct{})
	}
	keys := runtime.runtimeKeysByAuth[authID]
	if keys == nil {
		keys = make(map[string]struct{})
		runtime.runtimeKeysByAuth[authID] = keys
	}
	keys[runtimeKey] = struct{}{}
}

func (runtime *chatGPTWebAccountInfoRuntime) resolveCurrentTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) (chatgptwebauth.AccountInfoRefreshTarget, bool) {
	target, current := runtime.resolveCurrentTarget(target)
	if !current {
		return target, false
	}
	return runtime.bindCurrentTargetLocked(target), true
}

func (runtime *chatGPTWebAccountInfoRuntime) prepareWorkTargetForCommitLocked(
	work *chatGPTWebAccountInfoWork,
) bool {
	if work == nil {
		return false
	}
	previousKey := chatGPTWebAccountInfoTargetKey(work.target)
	target, current := runtime.resolveCurrentTargetLocked(work.target)
	if !current {
		return false
	}
	if work.epochRef != nil && previousKey != chatGPTWebAccountInfoTargetKey(target) {
		return false
	}
	work.target = target
	return true
}

func (runtime *chatGPTWebAccountInfoRuntime) currentAuthEpochLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) uint64 {
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if runtimeKey == "" {
		return 0
	}
	if runtime.authEpoch == nil {
		runtime.authEpoch = make(map[string]uint64)
	}
	epoch := runtime.authEpoch[runtimeKey]
	if epoch == 0 {
		epoch = 1
		runtime.authEpoch[runtimeKey] = epoch
	}
	return epoch
}

func (runtime *chatGPTWebAccountInfoRuntime) assignWorkEpochLocked(work *chatGPTWebAccountInfoWork) {
	if work == nil {
		return
	}
	if work.epoch == 0 {
		work.epoch = runtime.currentAuthEpochLocked(work.target)
	}
	if work.epoch == 0 || work.epochRef != nil {
		return
	}
	if runtime.authEpochRefs == nil {
		runtime.authEpochRefs = make(map[string]int)
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	if runtimeKey == "" {
		return
	}
	runtime.authEpochRefs[runtimeKey]++
	work.epochRef = &chatGPTWebAccountInfoEpochRef{}
}

func (runtime *chatGPTWebAccountInfoRuntime) releaseWorkEpochLocked(work chatGPTWebAccountInfoWork) {
	if work.epochRef == nil || work.epochRef.released {
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	if runtimeKey == "" {
		return
	}
	references := runtime.authEpochRefs[runtimeKey]
	if references <= 0 {
		return
	}
	work.epochRef.released = true
	if references > 1 {
		runtime.authEpochRefs[runtimeKey] = references - 1
		return
	}
	delete(runtime.authEpochRefs, runtimeKey)
	delete(runtime.authEpoch, runtimeKey)
}

func (runtime *chatGPTWebAccountInfoRuntime) cleanupAuthEpochLocked(runtimeKey string) {
	runtimeKey = strings.TrimSpace(runtimeKey)
	if runtimeKey == "" || runtime.authEpochRefs[runtimeKey] > 0 {
		return
	}
	delete(runtime.authEpochRefs, runtimeKey)
	delete(runtime.authEpoch, runtimeKey)
}

func (runtime *chatGPTWebAccountInfoRuntime) workEpochCurrentLocked(work chatGPTWebAccountInfoWork) bool {
	return work.epoch != 0 && work.epoch == runtime.currentAuthEpochLocked(work.target)
}

func (runtime *chatGPTWebAccountInfoRuntime) removeAuth(authID string) {
	runtime.removeAuthInstance(authID, "")
}

func (runtime *chatGPTWebAccountInfoRuntime) removeAuthInstance(authID, authInstanceID string) {
	if runtime == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	authInstanceID = strings.TrimSpace(authInstanceID)
	if authID == "" {
		return
	}
	runtime.mu.Lock()
	if runtime.closed {
		runtime.mu.Unlock()
		return
	}
	affectedRuntimeKeys := make(map[string]struct{})
	if authInstanceID != "" {
		affectedRuntimeKeys[chatGPTWebAccountInfoAuthInstanceKey(authID, authInstanceID)] = struct{}{}
	} else {
		for runtimeKey := range runtime.runtimeKeysByAuth[authID] {
			affectedRuntimeKeys[runtimeKey] = struct{}{}
		}
		// The unbound key covers state created before a runtime instance was
		// installed. The current binding covers older persisted state.
		affectedRuntimeKeys[authID] = struct{}{}
		if currentInstanceID := strings.TrimSpace(runtime.authInstances[authID]); currentInstanceID != "" {
			affectedRuntimeKeys[chatGPTWebAccountInfoAuthInstanceKey(authID, currentInstanceID)] = struct{}{}
		}
	}
	for runtimeKey := range affectedRuntimeKeys {
		_, instanceID, _ := strings.Cut(runtimeKey, "\x00")
		unavailable := runtime.unavailableTargetOutcome(chatgptwebauth.AccountInfoRefreshTarget{
			AuthID: authID, AuthInstanceID: instanceID,
		})
		epoch := runtime.authEpoch[runtimeKey]
		if epoch == 0 {
			epoch = 1
		}
		runtime.authEpoch[runtimeKey] = epoch + 1
		indices := runtime.queuedIndicesByTarget[runtimeKey]
		for index := range indices {
			if index < runtime.queueHead || index >= len(runtime.queue) {
				continue
			}
			work := runtime.queue[index]
			if chatGPTWebAccountInfoTargetKey(work.target) != runtimeKey {
				continue
			}
			runtime.completeTaskWorkLocked(work, unavailable)
			runtime.releaseWorkEpochLocked(work)
			runtime.queue[index] = chatGPTWebAccountInfoWork{}
			runtime.removeQueuedTargetLocked(work, index)
			if runtime.queuedCount > 0 {
				runtime.queuedCount--
			}
		}
		scheduleKeys := make([]string, 0, len(runtime.scheduledByTarget[runtimeKey]))
		for key := range runtime.scheduledByTarget[runtimeKey] {
			scheduleKeys = append(scheduleKeys, key)
		}
		for _, key := range scheduleKeys {
			entry := runtime.removeScheduleLocked(key)
			if entry != nil {
				runtime.completeTaskWorkLocked(entry.work, unavailable)
				runtime.releaseWorkEpochLocked(entry.work)
			}
		}
		if call := runtime.calls[runtimeKey]; call != nil {
			call.accepting = false
			delete(runtime.calls, runtimeKey)
			if call.cancel != nil {
				call.cancel()
			}
		}
		runtime.deletePendingTriggerLocked(runtimeKey)
		runtime.deletePeriodicPendingLocked(runtimeKey)
		delete(runtime.ambiguousImageRecheckAfter, runtimeKey)
		delete(runtime.inflight, runtimeKey)
		delete(runtime.inflightForce, runtimeKey)
		delete(runtime.inflightTask, runtimeKey)
		delete(runtime.inflightRecovery, runtimeKey)
		delete(runtime.states, runtimeKey)
		runtime.cleanupAuthEpochLocked(runtimeKey)
	}
	if runtime.queuedCount == 0 {
		clear(runtime.queue[runtime.queueHead:])
		runtime.queue = nil
		runtime.queueHead = 0
		clear(runtime.queuedByTarget)
		clear(runtime.queuedIndicesByTarget)
	}
	if authInstanceID == "" || runtime.authInstances[authID] == authInstanceID {
		delete(runtime.authInstances, authID)
	}
	if authInstanceID == "" {
		delete(runtime.runtimeKeysByAuth, authID)
	} else if keys := runtime.runtimeKeysByAuth[authID]; keys != nil {
		delete(keys, chatGPTWebAccountInfoAuthInstanceKey(authID, authInstanceID))
		if len(keys) == 0 {
			delete(runtime.runtimeKeysByAuth, authID)
		}
	}
	runtime.drainPendingTriggersLocked()
	runtime.drainPeriodicPendingLocked()
	runtime.cond.Broadcast()
	runtime.mu.Unlock()
	runtime.signalScheduler()
}

func (runtime *chatGPTWebAccountInfoRuntime) snapshot() chatgptwebauth.AccountInfoRuntimeSnapshot {
	if runtime == nil {
		return chatgptwebauth.AccountInfoRuntimeSnapshot{}
	}
	runtime.mu.Lock()
	immediateQueued := runtime.queueLengthLocked() + runtime.waiting
	for _, mode := range runtime.pendingTriggers {
		if mode != chatGPTWebAccountInfoTriggerNone {
			immediateQueued++
		}
	}
	queued := immediateQueued + len(runtime.periodicPendingByTarget)
	retryScheduled := 0
	taskRetryScheduled := 0
	transientRecoveryScheduled := 0
	quotaRecoveryScheduled := 0
	for key, entry := range runtime.scheduled {
		switch {
		case strings.HasPrefix(key, "recovery:"):
			quotaRecoveryScheduled++
		case entry != nil && entry.work.attempt > 1:
			retryScheduled++
			if entry.work.taskID != "" {
				taskRetryScheduled++
			} else {
				transientRecoveryScheduled++
			}
		}
	}
	failureCounts := make(map[string]uint64, len(runtime.failureCounts))
	for code, count := range runtime.failureCounts {
		failureCounts[code] = count
	}
	states := make(map[string]chatgptwebauth.AccountInfoAuthRuntimeState, len(runtime.states))
	for runtimeKey, state := range runtime.states {
		states[runtimeKey] = state
	}
	periodicScheduled := 0
	if runtime.periodicEnabledLocked() && !runtime.periodicNextAt.IsZero() {
		periodicScheduled = 1
	}
	snapshot := chatgptwebauth.AccountInfoRuntimeSnapshot{
		Busy:                       runtime.busy,
		Queued:                     queued,
		ImmediateQueued:            immediateQueued,
		Scheduled:                  len(runtime.scheduled),
		RetryScheduled:             retryScheduled,
		TaskRetryScheduled:         taskRetryScheduled,
		TransientRecoveryScheduled: transientRecoveryScheduled,
		QuotaRecoveryScheduled:     quotaRecoveryScheduled,
		PeriodicReviewScheduled:    periodicScheduled,
		PeriodicPending:            len(runtime.periodicPendingByTarget),
		PeriodicNextAt:             runtime.periodicNextAt,
		MaxAutomaticAttempts:       runtime.maxAutomaticAttemptsLocked(),
		Inflight:                   len(runtime.inflight),
		RefreshCount:               runtime.refreshCount,
		RetryCount:                 runtime.retryCount,
		FailedCount:                runtime.failedCount,
		LastError:                  chatgptwebauth.SafeQuotaError(runtime.lastError),
		LastFailure:                chatgptwebauth.SafeQuotaError(runtime.lastFailure),
		LastFailureAt:              runtime.lastFailureAt,
		LastSuccessAt:              runtime.lastSuccessAt,
		FailureCounts:              failureCounts,
		RecoveryStateCounts:        make(map[string]int),
	}
	runtime.mu.Unlock()

	if runtime.executor != nil && runtime.executor.manager != nil {
		for _, auth := range runtime.executor.manager.ChatGPTWebAuths() {
			if auth == nil {
				continue
			}
			runtimeKey := chatGPTWebAccountInfoAuthInstanceKey(auth.ID, auth.RuntimeInstanceID())
			state, exists := states[runtimeKey]
			if !exists {
				state = states[auth.ID]
			}
			applyChatGPTWebAccountInfoLifecycleRecoveryState(auth, &state)
			addChatGPTWebAccountInfoRecoveryStateCount(snapshot.RecoveryStateCounts, state.RecoveryState)
			delete(states, runtimeKey)
			delete(states, auth.ID)
		}
	}
	for _, state := range states {
		addChatGPTWebAccountInfoRecoveryStateCount(snapshot.RecoveryStateCounts, state.RecoveryState)
	}
	return snapshot
}

func addChatGPTWebAccountInfoRecoveryStateCount(counts map[string]int, state string) {
	state = strings.TrimSpace(state)
	if state == "" || state == chatgptwebauth.AccountInfoRecoveryIdle {
		return
	}
	counts[state]++
}

func (runtime *chatGPTWebAccountInfoRuntime) authState(authID string) chatgptwebauth.AccountInfoAuthRuntimeState {
	if runtime == nil {
		return chatgptwebauth.AccountInfoAuthRuntimeState{}
	}
	target, current := runtime.resolveCurrentTarget(chatgptwebauth.AccountInfoRefreshTarget{AuthID: authID})
	if !current {
		return chatgptwebauth.AccountInfoAuthRuntimeState{}
	}
	runtime.mu.Lock()
	target = runtime.bindCurrentTargetLocked(target)
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	state := runtime.states[runtimeKey]
	state.RecoveryMaxAttempts = runtime.maxAutomaticAttemptsLocked()
	if runtime.inflight[runtimeKey] > 0 ||
		runtime.pendingTriggers[runtimeKey] != chatGPTWebAccountInfoTriggerNone ||
		runtime.targetQueuedLocked(runtimeKey) {
		state.Refreshing = true
	}
	runtime.mu.Unlock()
	runtime.applyAuthLifecycleRecoveryState(target.AuthID, &state)
	return state
}

func (runtime *chatGPTWebAccountInfoRuntime) recoveryStates() map[string]string {
	result := make(map[string]string)
	if runtime == nil || runtime.executor == nil || runtime.executor.manager == nil {
		return result
	}
	runtime.mu.Lock()
	states := make(map[string]chatgptwebauth.AccountInfoAuthRuntimeState, len(runtime.states))
	for runtimeKey, state := range runtime.states {
		states[runtimeKey] = state
	}
	runtime.mu.Unlock()
	for _, auth := range runtime.executor.manager.ChatGPTWebAuths() {
		if auth == nil {
			continue
		}
		runtimeKey := chatGPTWebAccountInfoAuthInstanceKey(auth.ID, auth.RuntimeInstanceID())
		state, exists := states[runtimeKey]
		if !exists {
			state = states[auth.ID]
		}
		applyChatGPTWebAccountInfoLifecycleRecoveryState(auth, &state)
		if state.RecoveryState != "" && state.RecoveryState != chatgptwebauth.AccountInfoRecoveryIdle {
			result[auth.ID] = state.RecoveryState
		}
	}
	return result
}

func (runtime *chatGPTWebAccountInfoRuntime) applyAuthLifecycleRecoveryState(
	authID string,
	state *chatgptwebauth.AccountInfoAuthRuntimeState,
) {
	if runtime == nil || state == nil || runtime.executor == nil || runtime.executor.manager == nil {
		return
	}
	auth, ok := runtime.executor.manager.GetByID(strings.TrimSpace(authID))
	if !ok || auth == nil {
		return
	}
	applyChatGPTWebAccountInfoLifecycleRecoveryState(auth, state)
}

func applyChatGPTWebAccountInfoLifecycleRecoveryState(
	auth *cliproxyauth.Auth,
	state *chatgptwebauth.AccountInfoAuthRuntimeState,
) {
	if auth == nil || state == nil {
		return
	}
	switch auth.LifecycleState() {
	case cliproxyauth.LifecycleStateReloginPending:
		state.RecoveryState = chatgptwebauth.AccountInfoRecoveryReloginPending
		state.RecoveryStopReason = "relogin_pending"
	case cliproxyauth.LifecycleStateReauthRequired, cliproxyauth.LifecycleStateDead:
		state.RecoveryState = chatgptwebauth.AccountInfoRecoveryReauthRequired
		state.RecoveryStopReason = "reauth_required"
	case cliproxyauth.LifecycleStateInteractionRequired:
		reason := "interaction_required"
		if auth.Metadata != nil {
			if value, _ := auth.Metadata["lifecycle_reason"].(string); accountInfoUnverifiedCode(value) {
				reason = "account_unverified"
			}
		}
		state.RecoveryState = chatgptwebauth.AccountInfoRecoveryInteractionRequired
		state.RecoveryStopReason = reason
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) hasPassiveAuthState(authID, authInstanceID string) bool {
	if runtime == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	authInstanceID = strings.TrimSpace(authInstanceID)
	if authID == "" {
		return false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	runtimeKey := chatGPTWebAccountInfoAuthInstanceKey(authID, authInstanceID)
	if authInstanceID != "" {
		if runtime.authInstances[authID] == authInstanceID {
			return true
		}
		return runtime.hasPassiveRuntimeKeyLocked(runtimeKey)
	}
	if _, ok := runtime.authInstances[authID]; ok {
		return true
	}
	for key := range runtime.runtimeKeysByAuth[authID] {
		if runtime.hasPassiveRuntimeKeyLocked(key) {
			return true
		}
	}
	return runtime.hasPassiveRuntimeKeyLocked(authID)
}

func (runtime *chatGPTWebAccountInfoRuntime) hasPassiveRuntimeKeyLocked(runtimeKey string) bool {
	if runtime == nil || strings.TrimSpace(runtimeKey) == "" {
		return false
	}
	if _, ok := runtime.states[runtimeKey]; ok {
		return true
	}
	return runtime.inflight[runtimeKey] > 0 ||
		runtime.pendingTriggers[runtimeKey] != chatGPTWebAccountInfoTriggerNone ||
		runtime.periodicTargetPendingLocked(runtimeKey) ||
		runtime.authEpochRefs[runtimeKey] > 0 ||
		runtime.calls[runtimeKey] != nil ||
		runtime.targetQueuedLocked(runtimeKey) ||
		len(runtime.scheduledByTarget[runtimeKey]) > 0
}
