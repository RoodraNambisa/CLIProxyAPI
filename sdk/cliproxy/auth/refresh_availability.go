package auth

import "time"

// Only a guarded inference verification or explicit reset may recover an
// active cooldown. A request admitted before a later failure is not proof.
func preserveInFlightCooldown(state *ModelState, instance string, now time.Time, observed ...time.Time) bool {
	// MarkResult is also a public, explicit SDK recovery signal. Only the
	// execution path supplies an instance or a replay observation.
	if (instance != "" || len(observed) != 0) && state != nil && state.fixedCooldown && state.NextRetryAfter.After(now) {
		return true
	}
	// A replay after token renewal can prove recovery from its own 401.
	if state != nil && state.Status != StatusDisabled && len(observed) > 0 && state.LastError != nil && state.LastError.HTTPStatus == 401 && state.NextRetryAfter.Equal(observed[0]) {
		return false
	}
	return state != nil && (state.Status == StatusDisabled || instance != "" && state.Unavailable && state.NextRetryAfter.After(now))
}

func refreshMustKeepAvailability(a *Auth, now time.Time) bool {
	if a.Disabled || a.Status == StatusDisabled || activeLifecycleCooldown(a, now) {
		return true
	}
	for _, state := range a.ModelStates {
		if state != nil && state.Status == StatusDisabled {
			return true
		}
	}
	return false
}
