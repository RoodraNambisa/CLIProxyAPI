package auth

import (
	"context"
	"net/http"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/tidwall/gjson"
)

func (m *Manager) cooldownSkippedForStatus(statusCode int, contexts ...context.Context) bool {
	if m == nil || statusCode == 0 {
		return false
	}
	for _, code := range m.requestCooldownRules(contexts...).noCooldownStatusCodes {
		if code == statusCode {
			return true
		}
	}
	return false
}

type fixedErrorCooldownMatch struct {
	cooldown time.Duration
	scope    string
}

func (m *Manager) fixedErrorCooldownForResult(err *Error, contexts ...context.Context) (fixedErrorCooldownMatch, bool) {
	statusCode := statusCodeFromResult(err)
	if m == nil || err == nil {
		return fixedErrorCooldownMatch{}, false
	}
	rules := m.requestCooldownRules(contexts...).fixedErrorCooldowns
	if len(rules) == 0 {
		return fixedErrorCooldownMatch{}, false
	}
	errorText := fixedErrorCooldownMatchText(err)
	lowerText := strings.ToLower(errorText)
	for _, rule := range rules {
		if rule.StatusCode != 0 && rule.StatusCode != statusCode {
			continue
		}
		needle := strings.ToLower(strings.TrimSpace(rule.MessageContains))
		if rule.StatusCode == 0 && needle == "" {
			continue
		}
		if needle != "" && !strings.Contains(lowerText, needle) {
			continue
		}
		if rule.CooldownSeconds <= 0 {
			continue
		}
		scope := strings.ToLower(strings.TrimSpace(rule.Scope))
		switch scope {
		case "", cooldownScopeModel:
			scope = cooldownScopeModel
		case cooldownScopeAuth:
		default:
			continue
		}
		return fixedErrorCooldownMatch{
			cooldown: time.Duration(rule.CooldownSeconds) * time.Second,
			scope:    scope,
		}, true
	}
	return fixedErrorCooldownMatch{}, false
}

func fixedErrorCooldownMatchText(err *Error) string {
	if err == nil {
		return ""
	}
	message := strings.TrimSpace(err.Message)
	if message == "" {
		return ""
	}
	if parsed := gjson.Parse(message); parsed.Exists() {
		if value := strings.TrimSpace(parsed.Get("error.message").String()); value != "" {
			return value
		}
		if value := strings.TrimSpace(parsed.Get("message").String()); value != "" {
			return value
		}
	}
	return message
}

func clientRegistrySupportsExecutionModel(authID, model string) bool {
	target := canonicalModelKey(model)
	if strings.TrimSpace(authID) == "" || target == "" {
		return false
	}
	for _, registered := range registry.GetGlobalRegistry().GetModelsForClient(authID) {
		if registered == nil {
			continue
		}
		if canonicalModelKey(registered.ID) == target || canonicalModelKey(registered.UpstreamID) == target {
			return true
		}
	}
	return false
}

func ensureModelState(auth *Auth, model string) *ModelState {
	model = canonicalModelKey(model)
	if auth == nil || model == "" {
		return nil
	}
	normalizeModelStates(auth)
	if auth.ModelStates == nil {
		auth.ModelStates = make(map[string]*ModelState)
	}
	if state, ok := auth.ModelStates[model]; ok && state != nil {
		return state
	}
	state := &ModelState{Status: StatusActive}
	auth.ModelStates[model] = state
	return state
}

func resetModelState(state *ModelState, now time.Time) {
	if state == nil {
		return
	}
	state.Unavailable = false
	state.fixedCooldown = false
	state.Status = StatusActive
	state.StatusMessage = ""
	state.NextRetryAfter = time.Time{}
	state.LastError = nil
	state.Quota = QuotaState{}
	state.UpdatedAt = now
}

func modelStateIsClean(state *ModelState) bool {
	if state == nil {
		return true
	}
	if state.Status != StatusActive {
		return false
	}
	if state.Unavailable || state.StatusMessage != "" || !state.NextRetryAfter.IsZero() || state.LastError != nil {
		return false
	}
	if state.Quota.Exceeded || state.Quota.Reason != "" || !state.Quota.NextRecoverAt.IsZero() || state.Quota.BackoffLevel != 0 || state.Quota.StrikeCount != 0 {
		return false
	}
	return true
}

// HasAccountMaintenanceQuotaExceeded reports whether account-level quota
// maintenance may act on this auth. ChatGPT Web image quota is model-scoped.
func (auth *Auth) HasAccountMaintenanceQuotaExceeded() bool {
	if auth == nil || !auth.Quota.Exceeded {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) ||
		auth.CooldownScope == cooldownScopeAuth {
		return true
	}
	imageQuotaProjected := false
	for model, state := range auth.ModelStates {
		if state == nil || !state.Quota.Exceeded {
			continue
		}
		if !chatGPTWebImageModelProjection(auth, model) {
			return true
		}
		imageQuotaProjected = true
	}
	return !imageQuotaProjected
}

func updateAggregatedAvailability(auth *Auth, now time.Time) {
	if auth == nil {
		return
	}
	preserveAuthWideCooldown := hasActiveAuthWideCooldown(auth, now)
	authWideNextRetry := auth.NextRetryAfter
	authWideQuota := auth.Quota
	if len(auth.ModelStates) == 0 {
		if preserveAuthWideCooldown {
			return
		}
		clearAggregatedAvailability(auth)
		return
	}
	allUnavailable := true
	earliestRetry := time.Time{}
	quotaExceeded := false
	quotaRecover := time.Time{}
	maxBackoffLevel := 0
	maxStrikeCount := 0
	hasState := false
	for _, state := range auth.ModelStates {
		if state == nil {
			continue
		}
		hasState = true
		stateUnavailable := false
		if state.Status == StatusDisabled {
			stateUnavailable = true
		} else if state.Unavailable {
			if state.NextRetryAfter.IsZero() {
				stateUnavailable = false
			} else if state.NextRetryAfter.After(now) {
				stateUnavailable = true
				if earliestRetry.IsZero() || state.NextRetryAfter.Before(earliestRetry) {
					earliestRetry = state.NextRetryAfter
				}
			} else {
				state.Unavailable = false
				state.NextRetryAfter = time.Time{}
			}
		}
		if !stateUnavailable {
			allUnavailable = false
		}
		if state.Quota.Exceeded {
			quotaExceeded = true
			if quotaRecover.IsZero() || (!state.Quota.NextRecoverAt.IsZero() && state.Quota.NextRecoverAt.Before(quotaRecover)) {
				quotaRecover = state.Quota.NextRecoverAt
			}
			if state.Quota.BackoffLevel > maxBackoffLevel {
				maxBackoffLevel = state.Quota.BackoffLevel
			}
			if state.Quota.StrikeCount > maxStrikeCount {
				maxStrikeCount = state.Quota.StrikeCount
			}
		}
	}
	if !hasState {
		if preserveAuthWideCooldown {
			return
		}
		clearAggregatedAvailability(auth)
		return
	}
	if preserveAuthWideCooldown {
		auth.Unavailable = true
		auth.NextRetryAfter = authWideNextRetry
		auth.CooldownScope = cooldownScopeAuth
		auth.Quota = authWideQuota
		return
	}
	auth.fixedCooldown = false
	auth.Unavailable = allUnavailable
	if allUnavailable {
		auth.NextRetryAfter = earliestRetry
		auth.CooldownScope = cooldownScopeModel
	} else {
		auth.NextRetryAfter = time.Time{}
		auth.CooldownScope = ""
	}
	if quotaExceeded {
		auth.Quota.Exceeded = true
		auth.Quota.Reason = "quota"
		auth.Quota.NextRecoverAt = quotaRecover
		auth.Quota.BackoffLevel = maxBackoffLevel
		auth.Quota.StrikeCount = maxStrikeCount
	} else {
		auth.Quota.Exceeded = false
		auth.Quota.Reason = ""
		auth.Quota.NextRecoverAt = time.Time{}
		auth.Quota.BackoffLevel = 0
		auth.Quota.StrikeCount = 0
	}
}

func hasActiveAuthWideCooldown(auth *Auth, now time.Time) bool {
	return auth != nil && auth.Unavailable && auth.CooldownScope == cooldownScopeAuth && auth.NextRetryAfter.After(now)
}

func clearAggregatedAvailability(auth *Auth) {
	if auth == nil {
		return
	}
	auth.Unavailable = false
	auth.fixedCooldown = false
	auth.NextRetryAfter = time.Time{}
	auth.CooldownScope = ""
	auth.Quota = QuotaState{}
}

func hasModelError(auth *Auth, now time.Time) bool {
	if auth == nil || len(auth.ModelStates) == 0 {
		return false
	}
	for _, state := range auth.ModelStates {
		if state == nil {
			continue
		}
		if state.LastError != nil {
			return true
		}
		if state.Status == StatusError {
			if state.Unavailable && (state.NextRetryAfter.IsZero() || state.NextRetryAfter.After(now)) {
				return true
			}
		}
	}
	return false
}

func clearAuthStateOnSuccess(auth *Auth, now time.Time) {
	if auth == nil {
		return
	}
	auth.Unavailable = false
	auth.fixedCooldown = false
	auth.Status = StatusActive
	auth.StatusMessage = ""
	auth.Quota.Exceeded = false
	auth.Quota.Reason = ""
	auth.Quota.NextRecoverAt = time.Time{}
	auth.Quota.BackoffLevel = 0
	auth.Quota.StrikeCount = 0
	auth.LastError = nil
	auth.NextRetryAfter = time.Time{}
	auth.CooldownScope = ""
	auth.UpdatedAt = now
}

func cooldownTime(now time.Time, defaultCooldown time.Duration, fixed fixedErrorCooldownMatch, hasFixed, disableCooling bool) time.Time {
	if disableCooling {
		return time.Time{}
	}
	cooldown := defaultCooldown
	if hasFixed {
		cooldown = fixed.cooldown
	}
	if cooldown <= 0 {
		return time.Time{}
	}
	return now.Add(cooldown)
}

func applyAuthWideCooldown(auth *Auth, cooldown time.Duration, now time.Time, disableCooling, fixed bool) {
	if auth == nil {
		return
	}
	auth.Unavailable = true
	auth.CooldownScope = cooldownScopeAuth
	auth.fixedCooldown = fixed
	auth.NextRetryAfter = cooldownTime(now, 0, fixedErrorCooldownMatch{cooldown: cooldown}, true, disableCooling)
}

func applyAuthFailureState(auth *Auth, resultErr *Error, retryAfter *time.Duration, now time.Time, skipCooling bool, fixed fixedErrorCooldownMatch, hasFixed bool, transientSeconds int) {
	if auth == nil {
		return
	}
	if isCredentialNeutralFailure(resultErr) {
		return
	}
	auth.Status = StatusError
	auth.UpdatedAt = now
	if resultErr != nil {
		auth.LastError = cloneError(resultErr)
		if resultErr.Message != "" {
			auth.StatusMessage = resultErr.Message
		}
	}
	if skipCooling || statusCodeFromResult(resultErr) == http.StatusNotFound || IsModelNotFoundError(resultErr) {
		// Without a model key, a model availability failure cannot justify
		// cooling every model on the credential.
		return
	}
	disableCooling := quotaCooldownDisabledForAuth(auth)
	auth.Unavailable = true
	auth.CooldownScope = cooldownScopeAuth
	auth.fixedCooldown = hasFixed
	statusCode := statusCodeFromResult(resultErr)
	switch statusCode {
	case 401:
		auth.StatusMessage = "unauthorized"
		if disableCooling {
			auth.NextRetryAfter = time.Time{}
		} else {
			auth.NextRetryAfter = cooldownTime(now, 30*time.Minute, fixed, hasFixed, disableCooling)
		}
	case 402, 403:
		auth.StatusMessage = "payment_required"
		if disableCooling {
			auth.NextRetryAfter = time.Time{}
		} else {
			auth.NextRetryAfter = cooldownTime(now, 30*time.Minute, fixed, hasFixed, disableCooling)
		}
	case 429:
		if isLimitResult(resultErr, transientRateLimitErrorCode) {
			auth.NextRetryAfter = capacityRetryTime(now, retryAfter, auth.Quota, disableCooling, fixed, hasFixed)
			auth.Unavailable = auth.NextRetryAfter.After(now)
			break
		}
		auth.StatusMessage = "quota exhausted"
		auth.Quota.Exceeded = true
		auth.Quota.Reason = "quota"
		auth.Quota.StrikeCount++
		var next time.Time
		if !disableCooling {
			if hasFixed {
				next = cooldownTime(now, 0, fixed, true, false)
			} else if retryAfter != nil {
				next = now.Add(*retryAfter)
			} else {
				cooldown, nextLevel := nextQuotaCooldown(auth.Quota.BackoffLevel, disableCooling)
				if cooldown > 0 {
					next = now.Add(cooldown)
				}
				auth.Quota.BackoffLevel = nextLevel
			}
		}
		auth.Quota.NextRecoverAt = next
		auth.NextRetryAfter = next
	case 408, 500, 502, 503, 504, 520, 521, 522, 523, 524, 525, 526:
		auth.StatusMessage = "transient upstream error"
		auth.Quota.Exceeded = false
		auth.Quota.Reason = ""
		auth.Quota.NextRecoverAt = time.Time{}
		auth.NextRetryAfter = transientRetryTime(now, transientSeconds, retryAfter, fixed, hasFixed, disableCooling)
	default:
		auth.Quota.Exceeded = false
		auth.Quota.Reason = ""
		auth.Quota.NextRecoverAt = time.Time{}
		if auth.StatusMessage == "" {
			auth.StatusMessage = "request failed"
		}
		if hasFixed {
			auth.NextRetryAfter = cooldownTime(now, 0, fixed, true, disableCooling)
		} else if requestScopedActionNeedsFallbackCooldown(resultErr) && !disableCooling {
			delay := time.Minute
			if retryAfter != nil {
				delay = *retryAfter
			}
			auth.NextRetryAfter = now.Add(delay)
		}
	}
}

// nextQuotaCooldown returns the next cooldown duration and updated backoff level for repeated quota errors.
func nextQuotaCooldown(prevLevel int, disableCooling bool) (time.Duration, int) {
	if prevLevel < 0 {
		prevLevel = 0
	}
	if disableCooling {
		return 0, prevLevel
	}
	cooldown := quotaBackoffBase * time.Duration(1<<prevLevel)
	if cooldown < quotaBackoffBase {
		cooldown = quotaBackoffBase
	}
	if cooldown >= quotaBackoffMax {
		return quotaBackoffMax, prevLevel
	}
	return cooldown, prevLevel + 1
}
