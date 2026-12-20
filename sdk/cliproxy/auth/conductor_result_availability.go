package auth

import (
	"context"
	"net/http"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

type resultClassification struct {
	status                                            int
	fixed                                             fixedErrorCooldownMatch
	hasFixed, modelNotFound                           bool
	imageQuota, image429, uploadLimited               bool
	authWide, dynamic, stale, removedWithAuthCooldown bool
}

func (m *Manager) classifyResultLocked(ctx context.Context, auth *Auth, outcome executionResult, models resultModels, modelNotFound bool) resultClassification {
	result, authInstanceID := outcome.Result, outcome.authInstanceID
	dynamicFixedCooldown, hasDynamicFixedCooldown := m.fixedErrorCooldownForResult(result.Error, ctx)
	resultStatusCode := statusCodeFromResult(result.Error)
	if modelNotFound || resultStatusCode == http.StatusNotFound {
		dynamicFixedCooldown.scope = cooldownScopeModel
	}
	chatGPTWebImageQuotaResult := result.Error != nil &&
		strings.EqualFold(strings.TrimSpace(result.Error.Code), "chatgpt_web_image_quota")
	uploadLimited := isChatGPTWebUploadLimitResult(auth, result)
	chatGPTWebImage429Result := resultStatusCode == http.StatusTooManyRequests &&
		chatGPTWebImageModelProjectionForModels(auth, result.Model, models.images)
	if (chatGPTWebImageQuotaResult || chatGPTWebImage429Result) && hasDynamicFixedCooldown {
		dynamicFixedCooldown.scope = cooldownScopeModel
	}
	chatGPTWebInFlightModelResult := authInstanceID != "" &&
		!uploadLimited &&
		result.Model != "" &&
		strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") &&
		(result.Success || !isInvalidGrantResultError(result.Error))
	authWideDynamicCooldown := chatGPTWebInFlightModelResult &&
		((hasDynamicFixedCooldown && dynamicFixedCooldown.scope == cooldownScopeAuth) ||
			(!hasDynamicFixedCooldown && resultStatusCode == http.StatusUnauthorized))

	dynamic := chatGPTWebInFlightModelResult && !authWideDynamicCooldown
	removed := chatGPTWebInFlightModelResult && !models.supports(result.Model)
	return resultClassification{
		status: resultStatusCode, fixed: dynamicFixedCooldown, hasFixed: hasDynamicFixedCooldown,
		modelNotFound: modelNotFound, imageQuota: chatGPTWebImageQuotaResult, image429: chatGPTWebImage429Result,
		uploadLimited: uploadLimited, authWide: authWideDynamicCooldown, dynamic: dynamic,
		stale: dynamic && removed, removedWithAuthCooldown: authWideDynamicCooldown && removed,
	}
}

func (m *Manager) updateResultAvailabilityLocked(ctx context.Context, auth *Auth, outcome executionResult, modelKey string, now time.Time, models resultModels, action resultClassification, observed []time.Time) (changes resultRegistryChanges) {
	result := outcome.Result

	// Preserve the ordering of explicit disable, authentication failures,
	// request-only failures, quota policy and stale model results.
	switch {
	case auth.Disabled || auth.Status == StatusDisabled:
		return changes
	case !result.Success && isInvalidGrantResultError(result.Error):
		disableAuthForInvalidGrant(auth, result.Error, now)
	case !result.Success && (outcome.availabilityNeutral || isCredentialNeutralFailure(result.Error)):
		return changes
	case !result.Success && modelKey != "" && action.status == http.StatusTooManyRequests &&
		!action.hasFixed && !action.uploadLimited && !action.imageQuota && !action.image429 && !action.stale &&
		m.requestCooldownRules(ctx).authQuota(auth, result.Error):
		applyAuthFailureState(auth, result.Error, result.RetryAfter, now, m.cooldownSkippedForStatus(action.status, ctx), action.fixed, false, 0)
	case action.uploadLimited:
		m.applyChatGPTWebUploadCooldown(ctx, auth, result, now)
	case action.stale:
		return changes
	case result.Success:
		changes.applySuccess(auth, outcome, modelKey, now, models, observed)
	default:
		m.applyFailedResultLocked(ctx, auth, result, modelKey, now, models, action, &changes)
	}
	return changes
}

func (changes *resultRegistryChanges) applySuccess(auth *Auth, outcome executionResult, modelKey string, now time.Time, models resultModels, observedUnauthorizedRetry []time.Time) {
	result, authInstanceID := outcome.Result, outcome.authInstanceID
	if modelKey != "" {
		state := ensureModelState(auth, result.Model)
		if !preserveInFlightCooldown(state, authInstanceID, now, observedUnauthorizedRetry...) && !chatGPTWebImageQuotaOwnedModelStateForModels(auth, result.Model, state, models.images) {
			resetModelState(state, now)
			changes.resumeModel = true
		}
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		for _, additionalModel := range outcome.additionalSuccessModels {
			additionalModel = strings.TrimSpace(additionalModel)
			if additionalModel == "" ||
				canonicalModelKey(additionalModel) == canonicalModelKey(result.Model) ||
				!models.supports(additionalModel) {
				continue
			}
			state := ensureModelState(auth, additionalModel)
			if !preserveInFlightCooldown(state, authInstanceID, now) && !chatGPTWebImageQuotaOwnedModelStateForModels(auth, additionalModel, state, models.images) {
				resetModelState(state, now)
				changes.additionalSuccessModelsApplied = append(changes.additionalSuccessModelsApplied, additionalModel)
			}
		}
	}
	if modelKey != "" || len(changes.additionalSuccessModelsApplied) > 0 {
		updateAggregatedAvailability(auth, now)
		if !hasModelError(auth, now) && !hasActiveAuthWideCooldown(auth, now) {
			auth.LastError = nil
			auth.StatusMessage = ""
			auth.Status = StatusActive
		}
		auth.UpdatedAt = now
	} else if authInstanceID == "" || !hasActiveAuthWideCooldown(auth, now) {
		clearAuthStateOnSuccess(auth, now)
	}
}
