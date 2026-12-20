package executor

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (runtime *chatGPTWebAccountInfoRuntime) scheduleRecoveryLocked(authID string, resetAt time.Time) bool {
	target := chatgptwebauth.AccountInfoRefreshTarget{Name: authID, AuthID: authID}
	target = runtime.bindCurrentTargetLocked(target)
	return runtime.scheduleRecoveryForTargetLocked(target, resetAt)
}

func (runtime *chatGPTWebAccountInfoRuntime) scheduleRecoveryForTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
	resetAt time.Time,
) bool {
	return runtime.scheduleRecoveryForTargetAtLocked(target, resetAt, resetAt)
}

func (runtime *chatGPTWebAccountInfoRuntime) scheduleRecoveryForTargetAtLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
	resetAt time.Time,
	due time.Time,
) bool {
	if !runtime.cfg.AutomaticRefreshEnabled() || strings.TrimSpace(target.AuthID) == "" {
		return false
	}
	var current bool
	target, current = runtime.resolveCurrentTargetLocked(target)
	if !current {
		return false
	}
	scheduleKey := "recovery:" + chatGPTWebAccountInfoTargetKey(target)
	if runtime.hasRecoveryWorkLocked(target, resetAt) {
		runtime.refreshNextScheduleStateForTargetLocked(target)
		return true
	}
	now := runtime.currentTime()
	if !due.After(now) {
		due = now
	}
	if jitter := runtime.recoveryJitter(); jitter > 0 {
		due = due.Add(jitter)
	}
	work := chatGPTWebAccountInfoWork{
		target:          target,
		force:           true,
		attempt:         1,
		automatic:       true,
		schedule:        scheduleKey,
		quotaStateKnown: true,
		exhausted:       true,
		quotaResetAt:    resetAt,
	}
	return runtime.scheduleLocked(work.schedule, due, work)
}

func chatGPTWebAccountInfoRecoveryWorkMatches(
	work chatGPTWebAccountInfoWork,
	target chatgptwebauth.AccountInfoRefreshTarget,
	resetAt time.Time,
) bool {
	return work.automatic &&
		work.quotaStateKnown &&
		work.exhausted &&
		chatGPTWebAccountInfoTargetKey(work.target) == chatGPTWebAccountInfoTargetKey(target) &&
		work.quotaResetAt.Equal(resetAt)
}

func (runtime *chatGPTWebAccountInfoRuntime) hasRecoveryWorkLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
	resetAt time.Time,
) bool {
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if inflightResetAt, ok := runtime.inflightRecovery[runtimeKey]; ok && inflightResetAt.Equal(resetAt) {
		return true
	}
	if (runtime.queuedByTarget == nil || runtime.queuedIndicesByTarget == nil) && runtime.queueLengthLocked() > 0 {
		runtime.rebuildQueuedTargetsLocked()
	}
	for index := range runtime.queuedIndicesByTarget[runtimeKey] {
		if index < runtime.queueHead || index >= len(runtime.queue) {
			continue
		}
		work := runtime.queue[index]
		if chatGPTWebAccountInfoRecoveryWorkMatches(work, target, resetAt) {
			return true
		}
	}
	for _, entry := range runtime.scheduledByTarget[runtimeKey] {
		if entry != nil && chatGPTWebAccountInfoRecoveryWorkMatches(entry.work, target, resetAt) {
			return true
		}
	}
	return false
}

func (runtime *chatGPTWebAccountInfoRuntime) clearInflightRecoveryLocked(
	work chatGPTWebAccountInfoWork,
) {
	if !work.automatic || !work.quotaStateKnown || !work.exhausted {
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	if resetAt, ok := runtime.inflightRecovery[runtimeKey]; ok && resetAt.Equal(work.quotaResetAt) {
		delete(runtime.inflightRecovery, runtimeKey)
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) syncRecoveryScheduleLocked(authID string, exhausted bool, resetAt time.Time) {
	target := chatgptwebauth.AccountInfoRefreshTarget{Name: authID, AuthID: authID}
	target = runtime.bindCurrentTargetLocked(target)
	runtime.syncRecoveryScheduleForTargetLocked(target, exhausted, resetAt, 0)
}

func (runtime *chatGPTWebAccountInfoRuntime) syncRecoveryScheduleForTargetLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
	exhausted bool,
	resetAt time.Time,
	retryAfter time.Duration,
) {
	if strings.TrimSpace(target.AuthID) == "" {
		return
	}
	key := "recovery:" + chatGPTWebAccountInfoTargetKey(target)
	if runtime.automaticRecoveryBlockedLocked(chatGPTWebAccountInfoTargetKey(target)) {
		if entry := runtime.removeScheduleLocked(key); entry != nil {
			runtime.releaseWorkEpochLocked(entry.work)
		}
		return
	}
	if !runtime.cfg.AutomaticRefreshEnabled() {
		if entry := runtime.removeScheduleLocked(key); entry != nil {
			runtime.releaseWorkEpochLocked(entry.work)
		}
		return
	}
	if !exhausted {
		if entry := runtime.removeScheduleLocked(key); entry != nil {
			runtime.releaseWorkEpochLocked(entry.work)
		}
		return
	}
	now := runtime.currentTime()
	due := resetAt
	if due.IsZero() || !due.After(now) {
		delay := chatGPTWebAccountInfoExpiredRecoveryBackoff
		if retryAfter = clampChatGPTWebAccountInfoRetryAfter(retryAfter); retryAfter > delay {
			delay = retryAfter
		}
		due = now.Add(delay)
	}
	runtime.scheduleRecoveryForTargetAtLocked(target, resetAt, due)
}

func (runtime *chatGPTWebAccountInfoRuntime) syncCanceledWorkRecoveryLocked(
	work chatGPTWebAccountInfoWork,
) {
	if !work.quotaStateKnown {
		return
	}
	target, managed, exhausted, resetAt := runtime.currentQuotaScheduleStateLocked(work.target)
	if !managed {
		target = work.target
		exhausted = work.exhausted
		resetAt = work.quotaResetAt
	}
	runtime.syncRecoveryScheduleForTargetLocked(target, exhausted, resetAt, 0)
}

func (runtime *chatGPTWebAccountInfoRuntime) retryDelay(attempt int, authID string) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := 5 * time.Minute
	for index := 1; index < attempt && delay < chatGPTWebAccountInfoMaxRetryBackoff; index++ {
		delay *= 2
	}
	if delay > chatGPTWebAccountInfoMaxRetryBackoff {
		delay = chatGPTWebAccountInfoMaxRetryBackoff
	}
	delay += stableChatGPTWebAccountInfoRetryJitter(
		authID,
		attempt,
		time.Duration(runtime.cfg.RecoveryJitterSeconds)*time.Second,
	)
	if delay > chatGPTWebAccountInfoMaxRetryBackoff {
		return chatGPTWebAccountInfoMaxRetryBackoff
	}
	return delay
}

func (runtime *chatGPTWebAccountInfoRuntime) automaticRetryLimitLocked() int {
	if runtime == nil || runtime.cfg.MaxRetries <= 0 {
		return 0
	}
	return min(runtime.cfg.MaxRetries, chatgptwebauth.AccountInfoRecoveryMaxAutomaticRetryCount)
}

func (runtime *chatGPTWebAccountInfoRuntime) maxAutomaticAttemptsLocked() int {
	return runtime.automaticRetryLimitLocked() + 1
}

func (runtime *chatGPTWebAccountInfoRuntime) automaticRecoveryBlockedLocked(runtimeKey string) bool {
	if runtime == nil || strings.TrimSpace(runtimeKey) == "" {
		return false
	}
	switch runtime.states[strings.TrimSpace(runtimeKey)].RecoveryState {
	case chatgptwebauth.AccountInfoRecoveryManualRequired,
		chatgptwebauth.AccountInfoRecoveryReloginPending,
		chatgptwebauth.AccountInfoRecoveryReauthRequired,
		chatgptwebauth.AccountInfoRecoveryInteractionRequired:
		return true
	default:
		return false
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) resetRecoveryCycleLocked(target chatgptwebauth.AccountInfoRefreshTarget) {
	if runtime == nil {
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(target)
	if runtimeKey == "" {
		return
	}
	if entry := runtime.removeScheduleLocked("retry:" + runtimeKey); entry != nil {
		runtime.releaseWorkEpochLocked(entry.work)
	}
	if call := runtime.calls[runtimeKey]; call != nil && call.completed {
		delete(runtime.calls, runtimeKey)
	}
	runtime.deletePendingTriggerLocked(runtimeKey)
	runtime.deletePeriodicPendingLocked(runtimeKey)
	state := runtime.states[runtimeKey]
	state.RecoveryState = chatgptwebauth.AccountInfoRecoveryManualChecking
	state.RecoveryAttempts = 0
	state.RecoveryMaxAttempts = runtime.maxAutomaticAttemptsLocked()
	state.RecoveryStopReason = ""
	state.NextRefreshAt = time.Time{}
	runtime.states[runtimeKey] = state
}

func (runtime *chatGPTWebAccountInfoRuntime) restoreRecoveryCycleLocked(work chatGPTWebAccountInfoWork) {
	if runtime == nil || !work.recoveryCycleReset {
		return
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	if runtimeKey == "" {
		return
	}
	state := runtime.states[runtimeKey]
	if work.attempt > 1 {
		state.RecoveryState = chatgptwebauth.AccountInfoRecoveryManualRequired
		state.RecoveryAttempts = work.attempt - 1
		state.RecoveryMaxAttempts = runtime.maxAutomaticAttemptsLocked()
		state.RecoveryStopReason = "canceled"
		state.NextRefreshAt = time.Time{}
		runtime.states[runtimeKey] = state
		return
	}
	state.RecoveryState = work.previousRecoveryState
	state.RecoveryAttempts = work.previousAttempts
	state.RecoveryMaxAttempts = runtime.maxAutomaticAttemptsLocked()
	state.RecoveryStopReason = work.previousRecoveryStop
	state.ConsecutiveFailures = work.previousFailures
	state.NextRefreshAt = time.Time{}
	runtime.states[runtimeKey] = state
}

func stableChatGPTWebAccountInfoRetryJitter(authID string, attempt int, maximum time.Duration) time.Duration {
	if strings.TrimSpace(authID) == "" || maximum <= 0 {
		return 0
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d", strings.TrimSpace(authID), attempt)))
	fraction := float64(binary.LittleEndian.Uint64(sum[:8])>>11) / float64(uint64(1)<<53)
	return time.Duration(fraction * float64(maximum))
}

func (runtime *chatGPTWebAccountInfoRuntime) recoveryJitter() time.Duration {
	maximum := runtime.cfg.RecoveryJitterSeconds
	if maximum <= 0 {
		return 0
	}
	return time.Duration(runtime.fraction(1) * float64(maximum) * float64(time.Second))
}

func (runtime *chatGPTWebAccountInfoRuntime) fraction(scale float64) float64 {
	var data [8]byte
	if _, err := io.ReadFull(runtime.random, data[:]); err != nil {
		return 0
	}
	value := binary.LittleEndian.Uint64(data[:]) >> 11
	return (float64(value) / float64(uint64(1)<<53)) * scale
}

func (runtime *chatGPTWebAccountInfoRuntime) currentQuotaScheduleStateLocked(
	target chatgptwebauth.AccountInfoRefreshTarget,
) (chatgptwebauth.AccountInfoRefreshTarget, bool, bool, time.Time) {
	if runtime == nil || runtime.executor == nil || runtime.executor.manager == nil {
		return target, false, false, time.Time{}
	}
	auth, ok := runtime.executor.manager.GetByID(strings.TrimSpace(target.AuthID))
	if !ok || auth == nil {
		return target, true, false, time.Time{}
	}
	currentInstanceID := strings.TrimSpace(auth.RuntimeInstanceID())
	if target.AuthInstanceID != "" && strings.TrimSpace(target.AuthInstanceID) != currentInstanceID {
		return target, true, false, time.Time{}
	}
	target.AuthInstanceID = currentInstanceID
	target = runtime.bindCurrentTargetLocked(target)
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) ||
		auth.Disabled ||
		auth.Status == cliproxyauth.StatusDisabled ||
		!auth.LifecycleRefreshable() {
		return target, true, false, time.Time{}
	}
	credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential != nil || credential.QuotaState != chatgptwebauth.QuotaStateExhausted {
		return target, true, false, time.Time{}
	}
	resetAt, _ := time.Parse(time.RFC3339Nano, strings.TrimSpace(credential.ImageQuotaResetAt))
	return target, true, true, resetAt
}

func (runtime *chatGPTWebAccountInfoRuntime) restoreRecoverySchedules() {
	if runtime == nil || runtime.executor == nil || runtime.executor.manager == nil {
		return
	}
	runtime.mu.Lock()
	enabled := runtime.cfg.AutomaticRefreshEnabled()
	runtime.mu.Unlock()
	if !enabled {
		return
	}
	for _, auth := range runtime.executor.manager.ChatGPTWebAuths() {
		runtime.syncPersistedRecovery(auth)
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) syncPersistedRecovery(auth *cliproxyauth.Auth) {
	if runtime == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	target, current := runtime.resolveCurrentTarget(chatgptwebauth.AccountInfoRefreshTarget{
		Name:           authID,
		AuthID:         authID,
		AuthInstanceID: auth.RuntimeInstanceID(),
	})
	if !current {
		return
	}
	if runtime.beforePersistedRecoveryCommit != nil {
		runtime.beforePersistedRecoveryCommit()
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	target, managed, exhausted, resetAt := runtime.currentQuotaScheduleStateLocked(target)
	if !managed {
		target = runtime.bindCurrentTargetLocked(target)
		if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) &&
			!auth.Disabled &&
			auth.Status != cliproxyauth.StatusDisabled &&
			auth.LifecycleRefreshable() {
			credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
			if errCredential == nil && credential.QuotaState == chatgptwebauth.QuotaStateExhausted {
				exhausted = true
				resetAt, _ = time.Parse(time.RFC3339Nano, strings.TrimSpace(credential.ImageQuotaResetAt))
			}
		}
	}
	if exhausted {
		runtime.scheduleRecoveryForTargetLocked(target, resetAt)
		return
	}
	if entry := runtime.removeScheduleLocked("recovery:" + chatGPTWebAccountInfoTargetKey(target)); entry != nil {
		runtime.releaseWorkEpochLocked(entry.work)
	}
}
