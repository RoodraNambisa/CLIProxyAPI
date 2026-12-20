package auth

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"
)

type blockReason int

const (
	blockReasonNone blockReason = iota
	blockReasonCooldown
	blockReasonDisabled
	blockReasonOther
)

type priorityBlockInfo struct {
	earliest time.Time
	failures candidateFailureChoice
}

type modelCooldownError struct {
	model    string
	resetIn  time.Duration
	provider string
	cause    error
}

func newModelCooldownError(model, provider string, resetIn time.Duration) *modelCooldownError {
	if resetIn < 0 {
		resetIn = 0
	}
	return &modelCooldownError{
		model:    model,
		provider: provider,
		resetIn:  resetIn,
	}
}

func cooldownProviderForError(provider string) string {
	if provider == "mixed" {
		return ""
	}
	return provider
}

func newModelCooldownErrorUntil(model, provider string, earliest, now time.Time) *modelCooldownError {
	if now.IsZero() {
		now = time.Now()
	}
	return newModelCooldownError(model, cooldownProviderForError(provider), earliest.Sub(now))
}

func (e *modelCooldownError) Error() string {
	modelName := e.model
	if modelName == "" {
		modelName = "requested model"
	}
	message := fmt.Sprintf("All credentials for model %s are cooling down", modelName)
	if e.provider != "" {
		message = fmt.Sprintf("%s via provider %s", message, e.provider)
	}
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	displayDuration := e.resetIn
	if displayDuration > 0 && displayDuration < time.Second {
		displayDuration = time.Second
	} else {
		displayDuration = displayDuration.Round(time.Second)
	}
	errorBody := map[string]any{
		"code":          "model_cooldown",
		"message":       message,
		"model":         e.model,
		"reset_time":    displayDuration.String(),
		"reset_seconds": resetSeconds,
	}
	if e.provider != "" {
		errorBody["provider"] = e.provider
	}
	payload := map[string]any{"error": errorBody}
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Sprintf(`{"error":{"code":"model_cooldown","message":"%s"}}`, message)
	}
	return string(data)
}

func (e *modelCooldownError) StatusCode() int {
	return http.StatusTooManyRequests
}

func (e *modelCooldownError) Headers() http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	headers.Set("Retry-After", strconv.Itoa(resetSeconds))
	return headers
}

type authRPMLimitedError struct {
	priority int
	resetIn  time.Duration
}

func newAuthRPMLimitedError(resetIn time.Duration, priorities ...int) *authRPMLimitedError {
	priority := 0
	if len(priorities) > 0 {
		priority = priorities[0]
	}
	if resetIn < 0 {
		resetIn = 0
	}
	return &authRPMLimitedError{resetIn: resetIn, priority: priority}
}

func fillFirstRPMRetryAfterAt(rpmLimiter *fillFirstMinuteLimiter, now time.Time) time.Duration {
	if rpmLimiter != nil {
		return rpmLimiter.retryAfterAt(now)
	}
	if now.IsZero() {
		now = time.Now()
	}
	next := now.Truncate(time.Minute).Add(time.Minute)
	if !next.After(now) {
		next = next.Add(time.Minute)
	}
	return next.Sub(now)
}

func fillFirstLimiterNow(rpmLimiter *fillFirstMinuteLimiter) time.Time {
	if rpmLimiter != nil {
		return rpmLimiter.nowTime()
	}
	return time.Now()
}

func cooldownBeforeRPMReset(earliest time.Time, rpmRetryAfter time.Duration, now time.Time) bool {
	if earliest.IsZero() {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	return !earliest.After(now.Add(rpmRetryAfter))
}

func isAuthRPMLimitedError(err error) bool {
	_, ok := err.(*authRPMLimitedError)
	return ok
}

func shouldFallbackFromWebsocketFillFirstError(err error) bool {
	if isAuthRPMLimitedError(err) {
		return true
	}
	return isModelCooldownError(err)
}

func (e *authRPMLimitedError) Error() string {
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	payload := map[string]any{
		"error": map[string]any{
			"code":          "auth_rpm_limited",
			"message":       "All fill-first credentials reached their per-minute request limit",
			"reset_seconds": resetSeconds,
		},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return `{"error":{"code":"auth_rpm_limited","message":"All fill-first credentials reached their per-minute request limit"}}`
	}
	return string(data)
}

func (e *authRPMLimitedError) StatusCode() int {
	return http.StatusTooManyRequests
}

func (e *authRPMLimitedError) Headers() http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	headers.Set("Retry-After", strconv.Itoa(resetSeconds))
	return headers
}

func isAuthBlockedForModel(auth *Auth, model string, now time.Time) (bool, blockReason, time.Time) {
	expires, known := routingAccessTokenExpiration(auth)
	blocked, reason, next := isAuthBlockedForModelWithExpiry(auth, model, now, expires, known)
	if auth != nil && auth.selectionUploadRequired {
		return withChatGPTWebUploadBlock(blocked, reason, next, ChatGPTWebUploadCooldownUntil(auth), now)
	}
	return blocked, reason, next
}

// Indexed scheduling reuses expiry evidence parsed at credential update time.
func isAuthBlockedForModelWithExpiry(auth *Auth, model string, now, expires time.Time, hasExpiry bool) (bool, blockReason, time.Time) {
	if auth == nil {
		return true, blockReasonOther, time.Time{}
	}
	if auth.Disabled || auth.Status == StatusDisabled {
		return true, blockReasonDisabled, time.Time{}
	}
	if !auth.LifecycleSelectable() {
		return true, blockReasonOther, time.Time{}
	}
	if hasExpiry && !expires.After(now) {
		return true, blockReasonOther, time.Time{}
	}
	if auth.Unavailable && auth.CooldownScope == cooldownScopeAuth && auth.NextRetryAfter.After(now) {
		next := auth.NextRetryAfter
		if !auth.Quota.NextRecoverAt.IsZero() && auth.Quota.NextRecoverAt.After(now) {
			next = auth.Quota.NextRecoverAt
		}
		if next.Before(now) {
			next = now
		}
		if auth.Quota.Exceeded {
			return true, blockReasonCooldown, next
		}
		return true, blockReasonOther, next
	}
	if model != "" {
		if exhausted, resetAt := chatGPTWebImageQuotaBlocksModel(auth, model, now); exhausted {
			return true, blockReasonCooldown, resetAt
		}
		if len(auth.ModelStates) > 0 {
			return modelStatesBlock(auth.ModelStates, model, now)
		}
		return false, blockReasonNone, time.Time{}
	}
	if auth.Unavailable && auth.NextRetryAfter.After(now) {
		next := auth.NextRetryAfter
		if !auth.Quota.NextRecoverAt.IsZero() && auth.Quota.NextRecoverAt.After(now) {
			next = auth.Quota.NextRecoverAt
		}
		if next.Before(now) {
			next = now
		}
		if auth.Quota.Exceeded {
			return true, blockReasonCooldown, next
		}
		return true, blockReasonOther, next
	}
	return false, blockReasonNone, time.Time{}
}
