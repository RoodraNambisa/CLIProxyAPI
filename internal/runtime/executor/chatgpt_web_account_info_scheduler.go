package executor

import (
	"sort"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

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
	targetKey := chatGPTWebAccountInfoTargetKey(work.target)
	previous, ok := runtime.delayed.put(key, targetKey, due, work, runtime.accountInfoCapacityLocked())
	if !ok {
		if acquiredEpoch {
			runtime.releaseWorkEpochLocked(work)
		}
		return false
	}
	runtime.deletePeriodicPendingLocked(targetKey)
	if previous.epochRef != nil && previous.epochRef != work.epochRef {
		runtime.releaseWorkEpochLocked(previous)
	}
	if previous.target.AuthID != "" && (previous.target.AuthID != work.target.AuthID || previous.target.AuthInstanceID != work.target.AuthInstanceID) {
		runtime.refreshNextScheduleStateLocked(chatGPTWebAccountInfoTargetKey(previous.target))
	}
	runtime.refreshNextScheduleStateLocked(targetKey)
	runtime.signalScheduler()
	return true
}

func (runtime *chatGPTWebAccountInfoRuntime) removeScheduleLocked(key string) *chatGPTWebAccountInfoSchedule {
	entry := runtime.delayed.remove(strings.TrimSpace(key))
	if entry != nil {
		runtime.refreshNextScheduleStateLocked(entry.targetKey)
		runtime.signalScheduler()
	}
	return entry
}

func (runtime *chatGPTWebAccountInfoRuntime) refreshNextScheduleStateLocked(runtimeKey string) {
	if runtimeKey == "" {
		return
	}
	var earliest time.Time
	if first := runtime.delayed.firstFor(runtimeKey, false); first != nil {
		earliest = first.due
	}
	state := runtime.states[runtimeKey]
	state.NextRefreshAt = earliest
	runtime.states[runtimeKey] = state
}

func (runtime *chatGPTWebAccountInfoRuntime) schedulerLoop() {
	defer runtime.wg.Done()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		runtime.mu.Lock()
		next := runtime.delayed.peek()
		var nextDue time.Time
		if next != nil {
			nextDue = next.due
		}
		runtime.mu.Unlock()
		if next == nil {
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
			entry := runtime.delayed.peek()
			if entry == nil || entry.due.After(now) {
				break
			}
			runtime.delayed.remove(entry.key)
			runtime.refreshNextScheduleStateLocked(entry.targetKey)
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
				runtime.delayed.insert(entry, now.Add(30*time.Second))
				runtime.refreshNextScheduleStateLocked(entry.targetKey)
			}
		}
		runtime.mu.Unlock()
	}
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
	if runtime == nil || runtime.access.directory == nil {
		return nil
	}
	auths := runtime.access.directory.ChatGPTWebAuths()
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
	for key := range runtime.delayed.byKey {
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
	if entry := runtime.delayed.firstFor(runtimeKey, false); entry != nil {
		entry.work.importOnly = false
		return true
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
	if runtime.periodicPending.add(runtimeKey, target) {
		runtime.trackRuntimeTargetLocked(target)
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) periodicTargetPendingLocked(runtimeKey string) bool {
	return runtime != nil && runtime.periodicPending.has(strings.TrimSpace(runtimeKey))
}

func (runtime *chatGPTWebAccountInfoRuntime) deletePeriodicPendingLocked(runtimeKey string) {
	if runtime != nil {
		runtime.periodicPending.remove(strings.TrimSpace(runtimeKey))
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) drainPeriodicPendingLocked() {
	for runtime.periodicPending.len() > 0 {
		if !runtime.periodicEnabledLocked() || !runtime.hasAccountInfoCapacityLocked() {
			return
		}
		runtimeKey, stored := runtime.periodicPending.front()
		runtime.periodicPending.remove(runtimeKey)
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

func (runtime *chatGPTWebAccountInfoRuntime) clearPeriodicPendingLocked() {
	if runtime != nil {
		runtime.periodicPending.reset()
	}
}
