package auth

import (
	"context"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devinquota"
)

func (m *Manager) applyFailedResultLocked(ctx context.Context, auth *Auth, result Result, modelKey string, now time.Time, models resultModels, action resultClassification, changes *resultRegistryChanges) {
	if action.imageQuota {
		changes.imageQuotaSuspendModels = projectChatGPTWebImageQuotaExhausted(auth, models.images, now)
	}
	// Non-fixed quota scope was resolved by the request policy above.
	if action.hasFixed && action.fixed.scope == cooldownScopeAuth && isLimitResult(result.Error, credentialQuotaErrorCode) {
		applyAuthFailureState(auth, result.Error, result.RetryAfter, now, false, action.fixed, true, 0)
	} else if modelKey != "" {
		if action.authWide {
			skipCooling := !action.hasFixed && m.cooldownSkippedForStatus(action.status, ctx)
			auth.Status = StatusError
			auth.UpdatedAt = now
			if result.Error != nil {
				auth.LastError = cloneError(result.Error)
				auth.StatusMessage = result.Error.Message
			}
			if !skipCooling {
				cooldown := 30 * time.Minute
				if action.hasFixed {
					cooldown = action.fixed.cooldown
				}
				applyAuthWideCooldown(auth, cooldown, now, quotaCooldownDisabledForAuth(auth), action.hasFixed)
			}
		} else if !isRequestScopedNotFoundResultError(result.Error) {
			m.applyModelFailureLocked(ctx, auth, result, now, action, changes)
		}
	} else {
		statusCode := statusCodeFromResult(result.Error)
		fixedCooldown, hasFixedCooldown := m.fixedErrorCooldownForResult(result.Error, ctx)
		applyAuthFailureState(auth, result.Error, result.RetryAfter, now, !hasFixedCooldown && m.cooldownSkippedForStatus(statusCode, ctx), fixedCooldown, hasFixedCooldown, m.requestCooldownRules(ctx).transientSeconds)
	}
}

func (m *Manager) applyModelFailureLocked(ctx context.Context, auth *Auth, result Result, now time.Time, action resultClassification, changes *resultRegistryChanges) {
	state := ensureModelState(auth, result.Model)
	state.Status = StatusError
	state.UpdatedAt = now
	if result.Error != nil {
		state.LastError = cloneError(result.Error)
		state.StatusMessage = result.Error.Message
		auth.LastError = cloneError(result.Error)
		auth.StatusMessage = result.Error.Message
	}

	statusCode := action.status
	skipCooling := !action.hasFixed && m.cooldownSkippedForStatus(statusCode, ctx)
	disableCooling := quotaCooldownDisabledForAuth(auth)
	if auth.Provider == "meta" && statusCode == 404 && !action.hasFixed && !skipCooling && result.RetryAfter != nil && *result.RetryAfter > 0 {
		action.hasFixed = true
		action.fixed = fixedErrorCooldownMatch{scope: cooldownScopeModel, cooldown: *result.RetryAfter}
	}
	if statusCode == 429 && !action.hasFixed && !skipCooling && (auth.Provider == "meta" && metaSubscriptionLimited(result.Error.Message) || auth.Provider == "devin" && devinquota.DevinUsageQuotaExhaustionPeriod(result.Error.Message) != devinquota.DevinQuotaPeriodNone) {
		action.fixed.scope = cooldownScopeAuth
		action.fixed.cooldown, _ = nextQuotaCooldown(state.Quota.BackoffLevel, disableCooling)
		if result.RetryAfter != nil {
			action.fixed.cooldown = *result.RetryAfter
		}
		action.hasFixed = true
	}
	if action.hasFixed && action.fixed.scope == cooldownScopeAuth && !skipCooling {
		applyAuthWideCooldown(auth, action.fixed.cooldown, now, disableCooling, true)
	} else if !skipCooling {
		state.Unavailable = true
		state.fixedCooldown = action.hasFixed
	}

	if !skipCooling {
		m.applyModelRetryLocked(ctx, result, state, now, action, disableCooling, changes)
	}
	auth.Status = StatusError
	auth.UpdatedAt = now
	if !(action.hasFixed && action.fixed.scope == cooldownScopeAuth && !skipCooling) {
		updateAggregatedAvailability(auth, now)
	}
}

func (m *Manager) applyModelRetryLocked(ctx context.Context, result Result, state *ModelState, now time.Time, action resultClassification, disableCooling bool, changes *resultRegistryChanges) {
	fixedCooldown, hasFixedCooldown := action.fixed, action.hasFixed
	if action.modelNotFound {
		state.NextRetryAfter = cooldownTime(now, notFoundCooldown, fixedCooldown, hasFixedCooldown, disableCooling)
		if !disableCooling {
			changes.suspendReason = "model_not_found"
		}
		return
	}
	if isModelSupportResultError(result.Error) {
		state.NextRetryAfter = cooldownTime(now, 12*time.Hour, fixedCooldown, hasFixedCooldown, disableCooling)
		changes.suspendReason = "model_not_supported"
		return
	}
	if hasFixedCooldown && fixedCooldown.scope == cooldownScopeAuth {
		return
	}
	switch action.status {
	case 401, 402, 403, 404:
		if disableCooling {
			state.NextRetryAfter = time.Time{}
			return
		}
		delay := 30 * time.Minute
		changes.suspendReason = "payment_required"
		if action.status == 401 {
			changes.suspendReason = "unauthorized"
		}
		if action.status == 404 {
			delay = notFoundCooldown
			changes.suspendReason = "not_found"
		}
		state.NextRetryAfter = cooldownTime(now, delay, fixedCooldown, hasFixedCooldown, false)
	case 429:
		if isLimitResult(result.Error, transientRateLimitErrorCode) {
			state.NextRetryAfter = capacityRetryTime(now, result.RetryAfter, state.Quota, disableCooling, fixedCooldown, hasFixedCooldown)
			state.Unavailable = state.NextRetryAfter.After(now)
			break
		}
		var next time.Time
		backoffLevel := state.Quota.BackoffLevel
		strikeCount := state.Quota.StrikeCount + 1
		quotaReason := "quota"
		if action.imageQuota {
			quotaReason = "chatgpt_web_image_quota"
		}
		if !disableCooling {
			if hasFixedCooldown {
				next = cooldownTime(now, 0, fixedCooldown, true, false)
			} else if result.RetryAfter != nil {
				next = now.Add(*result.RetryAfter)
			} else {
				cooldown, nextLevel := nextQuotaCooldown(backoffLevel, disableCooling)
				if cooldown > 0 {
					next = now.Add(cooldown)
				}
				backoffLevel = nextLevel
			}
		}
		state.NextRetryAfter = next
		state.Quota = QuotaState{
			Exceeded:      true,
			Reason:        quotaReason,
			NextRecoverAt: next,
			BackoffLevel:  backoffLevel,
			StrikeCount:   strikeCount,
		}
		if !disableCooling {
			changes.suspendReason = quotaReason
			changes.setModelQuota = true
		}
	case 408, 500, 502, 503, 504, 520, 521, 522, 523, 524, 525, 526:
		state.NextRetryAfter = transientRetryTime(now, m.requestCooldownRules(ctx).transientSeconds, result.RetryAfter, fixedCooldown, hasFixedCooldown, disableCooling)
	default:
		if hasFixedCooldown {
			state.NextRetryAfter = cooldownTime(now, 0, fixedCooldown, true, disableCooling)
		} else if requestScopedActionNeedsFallbackCooldown(result.Error) && !disableCooling {
			delay := time.Minute
			if result.RetryAfter != nil {
				delay = *result.RetryAfter
			}
			state.NextRetryAfter = now.Add(delay)
		} else {
			state.NextRetryAfter = time.Time{}
		}
	}
}
