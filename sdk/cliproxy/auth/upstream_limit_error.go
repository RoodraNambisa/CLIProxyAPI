package auth

import (
	"net/http"
	"time"
)

const (
	credentialQuotaErrorCode    = "credential_quota"
	transientRateLimitErrorCode = "transient_rate_limit"
)

// Only an executor that recognized a structured upstream error can change the
// default model-scoped quota handling. Do not guess from the rendered message.
type upstreamLimitError interface {
	error
	IsCredentialScoped() bool
	IsTransientRateLimit() bool
}

func isLimitResult(err *Error, code string) bool {
	return err != nil && err.HTTPStatus == http.StatusTooManyRequests && err.Code == code
}

// Admission failures never advance quota backoff or shorten a concurrent quota reset.
func capacityRetryTime(now time.Time, hint *time.Duration, quota QuotaState, disabled bool, fixed fixedErrorCooldownMatch, hasFixed bool) time.Time {
	if disabled {
		return time.Time{}
	}
	delay := time.Minute
	if hint != nil {
		delay = *hint
	}
	next := cooldownTime(now, delay, fixed, hasFixed, false)
	if quota.Exceeded && quota.NextRecoverAt.After(now) && quota.NextRecoverAt.After(next) {
		return quota.NextRecoverAt
	}
	return next
}
