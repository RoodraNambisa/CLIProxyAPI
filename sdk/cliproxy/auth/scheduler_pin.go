package auth

// A fixed target can be looked up directly. The normal scheduler still
// handles cooldown diagnostics, weighted state and grouped fill limits.
func (m *modelScheduler) tryPinnedLocked(attempt *schedulerAttempt, rules candidateRules) (*Auth, error, bool) {
	id := attempt.pinned
	entry := m.entries[id]
	if entry == nil || !rules.member(entry) {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}, true
	}
	if entry.state != scheduledStateReady || !rules.allowed(entry) {
		return nil, nil, false
	}
	tier := entry.meta.priority
	settings := attempt.tier(tier)
	strategy := settings.strategy
	if strategy == schedulerStrategyWeightedRoundRobin || strategy == schedulerStrategyFillFirst && (settings.width > 1 || settings.rpm > 0) {
		return nil, nil, false
	}
	attempt.scheduler.requestLimiter.counters().candidates.Add(1)
	ok, block := attempt.scheduler.requestLimiter.tryAcquireAt(id, rules.policy(entry.auth), attempt.scheduler.requestLimiter.nowTime())
	if !ok {
		if block.limited() {
			return nil, newAuthRequestLimitedError(block), true
		}
		return nil, nil, false
	}
	if strategy == schedulerStrategyRoundRobin {
		m.readyByPriority[tier].all.lastPicked = id
	}
	return entry.auth, nil, true
}
