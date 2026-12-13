package auth

// A fixed target can be looked up directly. The normal scheduler still
// handles cooldown diagnostics, weighted state and grouped fill limits.
func (m *modelScheduler) tryPinnedLocked(id string, member, allowed func(*scheduledAuth) bool, strategyFor func(int) schedulerStrategy, group, rpm func(int) int, policy func(*Auth) authRequestLimitPolicy, limiter *authRequestWindowLimiter) (*Auth, error, bool) {
	entry := m.entries[id]
	if entry == nil || !member(entry) {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}, true
	}
	if entry.state != scheduledStateReady || !allowed(entry) {
		return nil, nil, false
	}
	tier := entry.meta.priority
	strategy := strategyFor(tier)
	if strategy == schedulerStrategyWeightedRoundRobin || strategy == schedulerStrategyFillFirst && (group(tier) > 1 || rpm(tier) > 0) {
		return nil, nil, false
	}
	selectionRuntime.candidates.Add(1)
	ok, block := limiter.tryAcquireAt(id, policy(entry.auth), limiter.nowTime())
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
