package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devinquota"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Result captures execution outcome used to adjust auth state.
type Result struct {
	// AuthID references the auth that produced this result.
	AuthID string
	// Provider is copied for convenience when emitting hooks.
	Provider string
	// Model is the upstream model identifier used for the request.
	Model string
	// Success marks whether the execution succeeded.
	Success bool
	// RetryAfter carries a provider supplied retry hint (e.g. 429 retryDelay).
	RetryAfter *time.Duration
	// Error describes the failure when Success is false.
	Error *Error
}

type executionResult struct {
	observedUnauthorizedRetry time.Time
	Result
	authInstanceID          string
	additionalSuccessModels []string
	imageSuccessCount       int64
	imageSuccessModels      []string
	quotaProjectionOnly     bool
	availabilityNeutral     bool
}

func resultForAuth(auth *Auth, provider, model string, success bool) executionResult {
	result := executionResult{Result: Result{Provider: provider, Model: model, Success: success}}
	if auth != nil {
		result.AuthID = auth.ID
		result.authInstanceID = auth.instanceID
		if success && len(auth.ModelStates) > 0 {
			if state := auth.ModelStates[canonicalModelKey(model)]; state != nil && state.LastError != nil && state.LastError.HTTPStatus == http.StatusUnauthorized {
				result.observedUnauthorizedRetry = state.NextRetryAfter
			}
		}
	}
	return result
}

func successfulExecutionResultForAuth(auth *Auth, provider, model string, opts cliproxyexecutor.Options) executionResult {
	result := resultForAuth(auth, provider, model, true)
	state, _ := opts.Metadata[cliproxyexecutor.ImageGenerationResultStateMetadataKey].(*cliproxyexecutor.ImageGenerationResultState)
	if state != nil && strings.EqualFold(strings.TrimSpace(provider), chatgptwebauth.Provider) {
		result.imageSuccessCount = state.TakeProducedCount()
		if result.imageSuccessCount == 0 && state.Succeeded() {
			result.imageSuccessCount = state.SucceededCount()
		}
	}
	if result.imageSuccessCount > 0 {
		result.imageSuccessModels = ChatGPTWebImageModelIDs(auth)
		for _, imageModel := range result.imageSuccessModels {
			if canonicalModelKey(model) != canonicalModelKey(imageModel) {
				result.additionalSuccessModels = append(result.additionalSuccessModels, imageModel)
			}
		}
	}
	return result
}

func imageQuotaProjectionResultForAuth(auth *Auth, provider, model string, opts cliproxyexecutor.Options) (executionResult, bool) {
	if !strings.EqualFold(strings.TrimSpace(provider), chatgptwebauth.Provider) {
		return executionResult{}, false
	}
	state, _ := opts.Metadata[cliproxyexecutor.ImageGenerationResultStateMetadataKey].(*cliproxyexecutor.ImageGenerationResultState)
	count := state.TakeProducedCount()
	if count <= 0 {
		return executionResult{}, false
	}
	result := resultForAuth(auth, provider, model, false)
	result.imageSuccessCount = count
	result.imageSuccessModels = ChatGPTWebImageModelIDs(auth)
	result.quotaProjectionOnly = true
	return result, true
}

func (m *Manager) projectFailedImageGenerationQuota(ctx context.Context, auth *Auth, provider, model string, opts cliproxyexecutor.Options) {
	if result, ok := imageQuotaProjectionResultForAuth(auth, provider, model, opts); ok {
		m.markExecutionResult(ctx, result)
	}
}

func executionResultModelForError(model string, err error) string {
	if err == nil {
		return model
	}
	type modelProvider interface {
		ExecutionResultModel() string
	}
	var target modelProvider
	if errors.As(err, &target) && target != nil {
		if override := strings.TrimSpace(target.ExecutionResultModel()); override != "" {
			return override
		}
	}
	return model
}

func executionResultErrorCode(err error) string {
	if err == nil {
		return ""
	}
	// Stream feedback keeps only the code, status, and formatted message.
	if statusCodeFromError(err) == http.StatusForbidden && clienterror.IsCloudflareSignatureBlock(http.StatusForbidden, err) {
		return cloudflareSignatureBlockCode
	}
	type codeProvider interface {
		ExecutionResultErrorCode() string
	}
	var target codeProvider
	if errors.As(err, &target) && target != nil {
		return strings.TrimSpace(target.ExecutionResultErrorCode())
	}
	if limit, ok := errors.AsType[upstreamLimitError](err); ok {
		if limit.IsCredentialScoped() {
			return credentialQuotaErrorCode
		}
		if limit.IsTransientRateLimit() {
			return transientRateLimitErrorCode
		}
	}
	if q, ok := errors.AsType[interface {
		error
		IsModelQuota() bool
	}](err); ok && q.IsModelQuota() {
		return "usage_limit_reached"
	}
	if direct, ok := errors.AsType[*Error](err); ok && direct != nil && direct.HTTPStatus == http.StatusTooManyRequests {
		return strings.TrimSpace(direct.Code)
	}
	if IsModelNotFoundError(err) {
		return "model_not_found"
	}
	return ""
}

// MarkResult records an execution result and notifies hooks.
func (m *Manager) MarkResult(ctx context.Context, result Result) {
	m.markResult(ctx, result, "", nil, 0, nil, false, false)
}

func (m *Manager) markExecutionResult(ctx context.Context, result executionResult, requestOptions ...cliproxyexecutor.Options) {
	m.markResult(
		ctx,
		result.Result,
		result.authInstanceID,
		result.additionalSuccessModels,
		result.imageSuccessCount,
		result.imageSuccessModels,
		result.quotaProjectionOnly,
		result.availabilityNeutral,
		result.observedUnauthorizedRetry,
	)
	if len(requestOptions) > 0 {
		if guard := requestRebindGuard(requestOptions[0]); guard != nil {
			guard.observe(result)
			if guard.never || guard.explicitPin {
				return
			}
		}
		m.releaseNotFoundSessionBinding(ctx, result, requestOptions[0])
	}
}

func resultWebModels(authID string) (map[string]struct{}, []string) {
	registeredModels := registry.GetGlobalRegistry().GetModelsForClient(authID)
	registeredExecutionModels := make(map[string]struct{}, len(registeredModels)*2)
	for _, registeredModel := range registeredModels {
		if registeredModel == nil {
			continue
		}
		if modelKey := canonicalModelKey(registeredModel.ID); modelKey != "" {
			registeredExecutionModels[modelKey] = struct{}{}
		}
		if modelKey := canonicalModelKey(registeredModel.UpstreamID); modelKey != "" {
			registeredExecutionModels[modelKey] = struct{}{}
		}
	}
	return registeredExecutionModels, chatGPTWebImageModelIDs(registeredModels)
}

func (m *Manager) markResult(
	ctx context.Context,
	result Result,
	authInstanceID string,
	additionalSuccessModels []string,
	imageSuccessCount int64,
	imageSuccessModels []string,
	quotaProjectionOnly bool,
	availabilityNeutral bool,
	observedUnauthorizedRetry ...time.Time,
) {
	if result.AuthID == "" {
		return
	}
	modelNotFound := IsModelNotFoundError(result.Error)
	if modelNotFound && result.Error.Code != "model_not_found" {
		result.Error = cloneError(result.Error)
		result.Error.Code = "model_not_found"
	}
	modelKey := canonicalModelKey(result.Model)
	if ctx == nil {
		ctx = context.Background()
	}
	webResult := strings.EqualFold(strings.TrimSpace(result.Provider), chatgptwebauth.Provider)
	asyncResultPersistence := webResult && m.canPersistResultAsynchronously(result)
	var unlockMutation func()
	if asyncResultPersistence {
		unlockMutation = m.lockResultMutation(result.AuthID)
	} else {
		var errLock error
		unlockMutation, errLock = m.lockAuthIDMutationContext(context.WithoutCancel(ctx), result.AuthID)
		if errLock != nil {
			logEntryWithRequestID(ctx).WithField("auth_id", result.AuthID).Warnf("failed to lock result mutation: %v", errLock)
			return
		}
	}
	mutationLocked := true
	unlockResultMutation := func() {
		if mutationLocked {
			mutationLocked = false
			unlockMutation()
		}
	}
	defer unlockResultMutation()

	// Only ChatGPT Web uses the registered model set for dynamic results
	// and image quota projection. The projection-only path already has IDs.
	var registeredExecutionModels map[string]struct{}
	var registeredImageModels []string
	if webResult && !quotaProjectionOnly {
		registeredExecutionModels, registeredImageModels = resultWebModels(result.AuthID)
	}
	supportsExecutionModel := func(model string) bool {
		_, supported := registeredExecutionModels[canonicalModelKey(model)]
		return supported
	}

	shouldResumeModel := false
	shouldSuspendModel := false
	suspendReason := ""
	clearModelQuota := false
	setModelQuota := false
	var additionalSuccessModelsApplied []string
	var imageQuotaSuspendModels []string
	imageQuotaEvidenceRefresh := false
	var (
		authSnapshot *Auth
		persistAuth  *Auth
	)
	if quotaProjectionOnly {
		newlyExhausted := false
		m.mu.Lock()
		if auth, ok := m.auths[result.AuthID]; ok && auth != nil &&
			(authInstanceID == "" || authInstanceID == auth.instanceID) {
			knownQuota := metadataInt(auth.Metadata["image_quota_remaining"]) != nil
			imageQuotaSuspendModels, newlyExhausted = projectChatGPTWebImageSuccess(
				auth,
				imageSuccessCount,
				imageSuccessModels,
				time.Now(),
			)
			if knownQuota {
				persistAuth = auth
			}
		}
		m.mu.Unlock()
		if persistAuth != nil {
			authSnapshot = m.snapshotResultStateForPersistence(ctx, persistAuth.ID, asyncResultPersistence)
		}
		m.upsertCurrentResultAuthState(authSnapshot)
		applyProjection := func() {
			for _, imageModel := range imageQuotaSuspendModels {
				registry.GetGlobalRegistry().SetModelQuotaExceeded(result.AuthID, imageModel)
				registry.GetGlobalRegistry().SuspendClientModel(result.AuthID, imageModel, "chatgpt_web_image_quota")
			}
		}
		stillCurrent := persistAuth != nil
		if stillCurrent && authInstanceID != "" {
			m.mu.RLock()
			current := m.auths[result.AuthID]
			stillCurrent = current != nil && current.instanceID == authInstanceID && !m.sessionCleanupPendingLocked(result.AuthID)
			m.mu.RUnlock()
		}
		if stillCurrent {
			applyProjection()
		}
		unlockResultMutation()
		if stillCurrent && newlyExhausted {
			m.triggerChatGPTWebImageQuotaEvidenceRefresh(result.AuthID, authInstanceID)
		}
		return
	}
	acceptedResult := authInstanceID == ""
	var errorRecord AuthErrorRecord
	if !result.Success && result.Error != nil {
		errorRecord = describeAuthError(result.Error)
		errorRecord.LastModel = boundedAuthErrorText(canonicalModelKey(result.Model), 256)
	}
	now := time.Time{}
	dynamicModelResult := false
	staleDynamicModelResult := false
	var beforeDynamicModelResult *Auth
	pendingDynamicFinalize := false
	finalizeAcceptedResultLocked := func(auth *Auth) {
		if auth == nil || staleDynamicModelResult {
			return
		}
		if result.Success && imageSuccessCount > 0 {
			var newlyExhausted bool
			imageQuotaSuspendModels, newlyExhausted = projectChatGPTWebImageSuccess(auth, imageSuccessCount, imageSuccessModels, now)
			imageQuotaEvidenceRefresh = imageQuotaEvidenceRefresh || newlyExhausted
		}
		persistAuth = auth
	}

	m.mu.Lock()
	// Provider is advisory on public results. If the installed credential
	// needs a catalog, read it outside the lock and recheck the instance.
	auth := m.auths[result.AuthID]
	if !webResult && auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		m.mu.Unlock()
		registeredExecutionModels, registeredImageModels = resultWebModels(result.AuthID)
		m.mu.Lock()
		auth = m.auths[result.AuthID]
	}
	if auth != nil && (authInstanceID == "" || authInstanceID == auth.instanceID) {
		acceptedResult = true
		now = time.Now()
		m.recordAuthErrorLocked(result.AuthID, errorRecord, now)
		if !auth.InferenceVerifiedAt.IsZero() && !result.Success && !availabilityNeutral && !isCredentialNeutralFailure(result.Error) {
			auth.InferenceVerifiedAt = time.Time{}
		}
		dynamicFixedCooldown, hasDynamicFixedCooldown := m.fixedErrorCooldownForResult(result.Error, ctx)
		resultStatusCode := statusCodeFromResult(result.Error)
		if modelNotFound || resultStatusCode == http.StatusNotFound {
			dynamicFixedCooldown.scope = cooldownScopeModel
		}
		chatGPTWebImageQuotaResult := result.Error != nil &&
			strings.EqualFold(strings.TrimSpace(result.Error.Code), "chatgpt_web_image_quota")
		uploadLimited := isChatGPTWebUploadLimitResult(auth, result)
		chatGPTWebImage429Result := resultStatusCode == http.StatusTooManyRequests &&
			chatGPTWebImageModelProjectionForModels(auth, result.Model, registeredImageModels)
		if (chatGPTWebImageQuotaResult || chatGPTWebImage429Result) && hasDynamicFixedCooldown {
			dynamicFixedCooldown.scope = cooldownScopeModel
		}
		chatGPTWebInFlightModelResult := authInstanceID != "" &&
			!uploadLimited &&
			result.Model != "" &&
			strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") &&
			!(!result.Success && isInvalidGrantResultError(result.Error))
		authWideDynamicCooldown := chatGPTWebInFlightModelResult &&
			((hasDynamicFixedCooldown && dynamicFixedCooldown.scope == cooldownScopeAuth) ||
				(!hasDynamicFixedCooldown && resultStatusCode == http.StatusUnauthorized))
		dynamicModelResult = chatGPTWebInFlightModelResult && !authWideDynamicCooldown
		staleDynamicModelResult = dynamicModelResult && !supportsExecutionModel(result.Model)
		removedDynamicModelWithAuthCooldown := authWideDynamicCooldown &&
			!supportsExecutionModel(result.Model)
		if dynamicModelResult && !staleDynamicModelResult {
			beforeDynamicModelResult = auth.Clone()
		}

		if auth.Disabled || auth.Status == StatusDisabled {
			// Preserve an explicit disabled state against late in-flight results.
		} else if !result.Success && isInvalidGrantResultError(result.Error) {
			disableAuthForInvalidGrant(auth, result.Error, now)
		} else if !result.Success && (availabilityNeutral || isCredentialNeutralFailure(result.Error)) {
			// Request faults and connection lifecycles do not change credential availability.
		} else if !result.Success && modelKey != "" && resultStatusCode == http.StatusTooManyRequests && !hasDynamicFixedCooldown && !uploadLimited && !chatGPTWebImageQuotaResult && !chatGPTWebImage429Result && !staleDynamicModelResult && m.requestCooldownRules(ctx).authQuota(auth, result.Error) {
			applyAuthFailureState(auth, result.Error, result.RetryAfter, now, m.cooldownSkippedForStatus(resultStatusCode, ctx), dynamicFixedCooldown, false, 0)
		} else if uploadLimited {
			m.applyChatGPTWebUploadCooldown(ctx, auth, result, now)
		} else if staleDynamicModelResult {
			// A dynamic catalog refresh already removed this model while the
			// request was in flight. Keep the result observable to hooks without
			// recreating stale per-model cooldown state.
		} else if result.Success {
			if modelKey != "" {
				state := ensureModelState(auth, result.Model)
				if !preserveInFlightCooldown(state, authInstanceID, now, observedUnauthorizedRetry...) && !chatGPTWebImageQuotaOwnedModelStateForModels(auth, result.Model, state, registeredImageModels) {
					resetModelState(state, now)
					shouldResumeModel = true
					clearModelQuota = true
				}
			}
			if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
				for _, additionalModel := range additionalSuccessModels {
					additionalModel = strings.TrimSpace(additionalModel)
					if additionalModel == "" ||
						canonicalModelKey(additionalModel) == canonicalModelKey(result.Model) ||
						!supportsExecutionModel(additionalModel) {
						continue
					}
					state := ensureModelState(auth, additionalModel)
					if !preserveInFlightCooldown(state, authInstanceID, now) && !chatGPTWebImageQuotaOwnedModelStateForModels(auth, additionalModel, state, registeredImageModels) {
						resetModelState(state, now)
						additionalSuccessModelsApplied = append(additionalSuccessModelsApplied, additionalModel)
					}
				}
			}
			if modelKey != "" || len(additionalSuccessModelsApplied) > 0 {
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
		} else {
			if chatGPTWebImageQuotaResult {
				imageQuotaSuspendModels = projectChatGPTWebImageQuotaExhausted(auth, registeredImageModels, now)
			}
			// Non-fixed quota scope was resolved by the request policy above.
			if hasDynamicFixedCooldown && dynamicFixedCooldown.scope == cooldownScopeAuth && isLimitResult(result.Error, credentialQuotaErrorCode) {
				applyAuthFailureState(auth, result.Error, result.RetryAfter, now, false, dynamicFixedCooldown, true, 0)
			} else if modelKey != "" {
				if authWideDynamicCooldown {
					skipCooling := !hasDynamicFixedCooldown && m.cooldownSkippedForStatus(resultStatusCode, ctx)
					auth.Status = StatusError
					auth.UpdatedAt = now
					if result.Error != nil {
						auth.LastError = cloneError(result.Error)
						auth.StatusMessage = result.Error.Message
					}
					if !skipCooling {
						cooldown := 30 * time.Minute
						if hasDynamicFixedCooldown {
							cooldown = dynamicFixedCooldown.cooldown
						}
						applyAuthWideCooldown(auth, cooldown, now, quotaCooldownDisabledForAuth(auth), hasDynamicFixedCooldown)
					}
				} else if !isRequestScopedNotFoundResultError(result.Error) {
					state := ensureModelState(auth, result.Model)
					state.Status = StatusError
					state.UpdatedAt = now
					if result.Error != nil {
						state.LastError = cloneError(result.Error)
						state.StatusMessage = result.Error.Message
						auth.LastError = cloneError(result.Error)
						auth.StatusMessage = result.Error.Message
					}

					statusCode := statusCodeFromResult(result.Error)
					fixedCooldown, hasFixedCooldown := m.fixedErrorCooldownForResult(result.Error, ctx)
					if modelNotFound || statusCode == http.StatusNotFound {
						fixedCooldown.scope = cooldownScopeModel
					}
					if (chatGPTWebImageQuotaResult || chatGPTWebImage429Result) && hasFixedCooldown {
						fixedCooldown.scope = cooldownScopeModel
					}
					skipCooling := !hasFixedCooldown && m.cooldownSkippedForStatus(statusCode, ctx)
					disableCooling := quotaCooldownDisabledForAuth(auth)
					if auth.Provider == "meta" && statusCode == 404 && !hasFixedCooldown && !skipCooling && result.RetryAfter != nil && *result.RetryAfter > 0 {
						hasFixedCooldown = true
						fixedCooldown = fixedErrorCooldownMatch{scope: cooldownScopeModel, cooldown: *result.RetryAfter}
					}
					if statusCode == 429 && !hasFixedCooldown && !skipCooling && (auth.Provider == "meta" && metaSubscriptionLimited(result.Error.Message) || auth.Provider == "devin" && devinquota.DevinUsageQuotaExhaustionPeriod(result.Error.Message) != devinquota.DevinQuotaPeriodNone) {
						fixedCooldown.scope = cooldownScopeAuth
						fixedCooldown.cooldown, _ = nextQuotaCooldown(state.Quota.BackoffLevel, disableCooling)
						if result.RetryAfter != nil {
							fixedCooldown.cooldown = *result.RetryAfter
						}
						hasFixedCooldown = true
					}
					if hasFixedCooldown && fixedCooldown.scope == cooldownScopeAuth && !skipCooling {
						applyAuthWideCooldown(auth, fixedCooldown.cooldown, now, disableCooling, true)
					} else if !skipCooling {
						state.Unavailable = true
						state.fixedCooldown = hasFixedCooldown
					}
					if modelNotFound && !skipCooling {
						state.NextRetryAfter = cooldownTime(now, notFoundCooldown, fixedCooldown, hasFixedCooldown, disableCooling)
						suspendReason = "model_not_found"
						shouldSuspendModel = !disableCooling
					} else if isModelSupportResultError(result.Error) && !skipCooling {
						next := cooldownTime(now, 12*time.Hour, fixedCooldown, hasFixedCooldown, disableCooling)
						state.NextRetryAfter = next
						suspendReason = "model_not_supported"
						shouldSuspendModel = true
					} else if !skipCooling && !(hasFixedCooldown && fixedCooldown.scope == cooldownScopeAuth) {
						switch statusCode {
						case 401:
							if disableCooling {
								state.NextRetryAfter = time.Time{}
							} else {
								next := cooldownTime(now, 30*time.Minute, fixedCooldown, hasFixedCooldown, disableCooling)
								state.NextRetryAfter = next
								suspendReason = "unauthorized"
								shouldSuspendModel = true
							}
						case 402, 403:
							if disableCooling {
								state.NextRetryAfter = time.Time{}
							} else {
								next := cooldownTime(now, 30*time.Minute, fixedCooldown, hasFixedCooldown, disableCooling)
								state.NextRetryAfter = next
								suspendReason = "payment_required"
								shouldSuspendModel = true
							}
						case 404:
							if disableCooling {
								state.NextRetryAfter = time.Time{}
							} else {
								next := cooldownTime(now, notFoundCooldown, fixedCooldown, hasFixedCooldown, disableCooling)
								state.NextRetryAfter = next
								suspendReason = "not_found"
								shouldSuspendModel = true
							}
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
							if chatGPTWebImageQuotaResult {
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
								suspendReason = quotaReason
								shouldSuspendModel = true
								setModelQuota = true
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

					auth.Status = StatusError
					auth.UpdatedAt = now
					if !(hasFixedCooldown && fixedCooldown.scope == cooldownScopeAuth && !skipCooling) {
						updateAggregatedAvailability(auth, now)
					}
				}
			} else {
				statusCode := statusCodeFromResult(result.Error)
				fixedCooldown, hasFixedCooldown := m.fixedErrorCooldownForResult(result.Error, ctx)
				applyAuthFailureState(auth, result.Error, result.RetryAfter, now, !hasFixedCooldown && m.cooldownSkippedForStatus(statusCode, ctx), fixedCooldown, hasFixedCooldown, m.requestCooldownRules(ctx).transientSeconds)
			}
		}

		if removedDynamicModelWithAuthCooldown {
			delete(auth.ModelStates, modelKey)
			if len(auth.ModelStates) == 0 {
				auth.ModelStates = nil
			}
		}
		if dynamicModelResult && !staleDynamicModelResult {
			pendingDynamicFinalize = true
		} else {
			finalizeAcceptedResultLocked(auth)
		}
		m.updateResultCatalogLocked(auth, result.Success)
	}
	m.mu.Unlock()
	if pendingDynamicFinalize {
		stillSupported := clientRegistrySupportsExecutionModel(result.AuthID, result.Model)
		m.mu.Lock()
		auth := m.auths[result.AuthID]
		if auth != nil && auth.instanceID == authInstanceID {
			if !stillSupported {
				*auth = *beforeDynamicModelResult
				shouldResumeModel = false
				shouldSuspendModel = false
				suspendReason = ""
				clearModelQuota = false
				setModelQuota = false
				additionalSuccessModelsApplied = nil
				staleDynamicModelResult = true
			}
			finalizeAcceptedResultLocked(auth)
			m.updateResultCatalogLocked(auth, result.Success)
		}
		m.mu.Unlock()
	}
	if persistAuth != nil {
		authSnapshot = m.snapshotResultStateForPersistence(ctx, persistAuth.ID, asyncResultPersistence)
	}
	m.upsertCurrentResultAuthState(authSnapshot)

	applyRegistryResult := func() {
		if clearModelQuota && modelKey != "" {
			registry.GetGlobalRegistry().ClearModelQuotaExceeded(result.AuthID, modelKey)
		}
		if setModelQuota && modelKey != "" {
			registry.GetGlobalRegistry().SetModelQuotaExceeded(result.AuthID, modelKey)
		}
		if shouldResumeModel {
			registry.GetGlobalRegistry().ResumeClientModel(result.AuthID, modelKey)
		} else if shouldSuspendModel {
			registry.GetGlobalRegistry().SuspendClientModel(result.AuthID, modelKey, suspendReason)
		}
		for _, additionalModel := range additionalSuccessModelsApplied {
			registry.GetGlobalRegistry().ClearModelQuotaExceeded(result.AuthID, additionalModel)
			registry.GetGlobalRegistry().ResumeClientModel(result.AuthID, additionalModel)
		}
		for _, imageModel := range imageQuotaSuspendModels {
			registry.GetGlobalRegistry().SetModelQuotaExceeded(result.AuthID, imageModel)
			registry.GetGlobalRegistry().SuspendClientModel(result.AuthID, imageModel, "chatgpt_web_image_quota")
		}
	}

	if authInstanceID != "" {
		m.mu.RLock()
		current := m.auths[result.AuthID]
		stillCurrent := current != nil && current.instanceID == authInstanceID && !m.sessionCleanupPendingLocked(result.AuthID)
		m.mu.RUnlock()
		if stillCurrent {
			applyRegistryResult()
		}
		unlockResultMutation()
		if !stillCurrent {
			return
		}
		m.mu.RLock()
		current = m.auths[result.AuthID]
		stillCurrent = current != nil && current.instanceID == authInstanceID && !m.sessionCleanupPendingLocked(result.AuthID)
		m.mu.RUnlock()
		if stillCurrent {
			if imageQuotaEvidenceRefresh {
				m.triggerChatGPTWebImageQuotaEvidenceRefresh(result.AuthID, authInstanceID)
			}
			m.Hook().OnResult(ctx, result)
		}
		return
	}

	applyRegistryResult()
	unlockResultMutation()
	if acceptedResult {
		if imageQuotaEvidenceRefresh {
			m.triggerChatGPTWebImageQuotaEvidenceRefresh(result.AuthID, authInstanceID)
		}
		m.Hook().OnResult(ctx, result)
	}
}

func (m *Manager) updateResultCatalogLocked(auth *Auth, success bool) {
	if success && m.resultCatalogCurrentLocked(auth) {
		// The quota timers depend on time and per-model state even if
		// neither of the two list projections changed.
		m.refreshChatGPTWebImageQuotaCheckLocked(auth, time.Now())
		return
	}
	m.updateManagementAuthCatalogLocked(auth)
}

// resultCatalogCurrentLocked avoids allocating another Auth and two maps
// for a successful request that only advances execution timestamps. Check the
// actual projections under m.mu, including edits made since request selection.
// Let the full catalog writer handle diagnostics and every uncertain case.
func (m *Manager) resultCatalogCurrentLocked(auth *Auth) bool {
	if auth.Status != StatusActive || auth.LastError != nil || auth.StatusMessage != "" || auth.Disabled || auth.Unavailable {
		return false
	}
	id := strings.TrimSpace(auth.ID)
	prev := m.managementAuthCatalog[id]
	if prev == nil || prev.Status != StatusActive || prev.LastError != nil || prev.StatusMessage != "" ||
		prev.Disabled || prev.Unavailable || prev.fillOrderRecord != auth.fillOrderRecord ||
		prev.ID != id || prev.Index != strings.TrimSpace(auth.Index) || prev.Provider != strings.TrimSpace(auth.Provider) ||
		prev.FileName != strings.TrimSpace(auth.FileName) || prev.Label != strings.TrimSpace(auth.Label) ||
		m.usageAuthCatalog[id] != usageAuthInfoLocked(auth, auth.Index) {
		return false
	}
	// Count the selected keys as well as comparing values to catch deletions.
	count := 0
	for _, key := range managementCatalogAttributeKeys {
		if value := strings.TrimSpace(auth.Attributes[key]); value != "" {
			if prev.Attributes[key] != value {
				return false
			}
			count++
		}
	}
	if count != len(prev.Attributes) {
		return false
	}
	count = 0
	for _, key := range managementCatalogMetadataKeys {
		value, ok := managementCatalogScalar(auth.Metadata[key])
		if !ok && key == "plan_type" {
			if plan := strings.TrimSpace(m.authPlanTypesByID[id]); plan != "" {
				value, ok = plan, true
			}
		}
		if ok {
			// managementCatalogScalar returns only comparable scalar values.
			if prev.Metadata[key] != value {
				return false
			}
			count++
		}
	}
	return count == len(prev.Metadata)
}
