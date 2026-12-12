package auth

import (
	"strings"
	"time"
)

// ExecutionResultErrorCode is the executor boundary. Never infer a credential-wide
// quota from an arbitrary 429 message or a temporary capacity signal.
func (rules cooldownRulesSnapshot) authQuota(a *Auth, err *Error) bool {
	if a == nil || err == nil {
		return false
	}
	var shared bool
	switch strings.ToLower(strings.TrimSpace(err.Code)) {
	case credentialQuotaErrorCode, "shared_quota_exhausted", "shared_quota", "subscription_quota_exhausted":
		shared = true
	case "usage_limit_reached", "quota_exhausted", "insufficient_quota":
	default:
		return false
	}
	if modelLevel, ok := rules.modelLevel[strings.ToLower(strings.TrimSpace(a.Provider))]; ok {
		return !modelLevel
	}
	return shared
}

func transientRetryTime(now time.Time, seconds int, retryAfter *time.Duration, fixed fixedErrorCooldownMatch, hasFixed, disabled bool) time.Time {
	if disabled {
		return time.Time{}
	}
	if hasFixed {
		return cooldownTime(now, 0, fixed, true, false)
	}
	if seconds < 0 {
		return time.Time{}
	}
	if retryAfter != nil {
		return now.Add(*retryAfter)
	}
	if seconds == 0 {
		seconds = 60
	}
	return now.Add(time.Duration(seconds) * time.Second)
}
