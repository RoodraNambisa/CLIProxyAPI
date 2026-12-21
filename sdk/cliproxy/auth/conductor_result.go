package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/clienterror"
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
	m.markResult(ctx, executionResult{Result: result})
}

func (m *Manager) markExecutionResult(ctx context.Context, result executionResult, requestOptions ...cliproxyexecutor.Options) {
	// A supplied observation (even zero) distinguishes a completed execution
	// from the public MarkResult recovery signal.
	m.markResult(ctx, result, result.observedUnauthorizedRetry)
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

// markResult serializes mutations for one credential. Never hold the manager
// mutex across registry reads, persistence or user-supplied hooks.
func (m *Manager) markResult(ctx context.Context, outcome executionResult, observedUnauthorizedRetry ...time.Time) {
	result := outcome.Result
	authInstanceID := outcome.authInstanceID
	if result.AuthID == "" {
		return
	}
	modelNotFound := IsModelNotFoundError(result.Error)
	if modelNotFound && result.Error.Code != "model_not_found" {
		result.Error = cloneError(result.Error)
		result.Error.Code = "model_not_found"
	}
	outcome.Result = result
	modelKey := canonicalModelKey(result.Model)
	if ctx == nil {
		ctx = context.Background()
	}
	webResult := strings.EqualFold(strings.TrimSpace(result.Provider), chatgptwebauth.Provider)
	asyncResultPersistence := webResult && m.canPersistResultAsynchronously(result)
	var unlockMutation func()
	if asyncResultPersistence {
		unlockMutation = m.outcomes.lockMutation(result.AuthID)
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

	if outcome.quotaProjectionOnly {
		refresh := m.projectImageResult(ctx, outcome, asyncResultPersistence)
		unlockResultMutation()
		if refresh {
			m.triggerChatGPTWebImageQuotaEvidenceRefresh(result.AuthID, authInstanceID)
		}
		return
	}

	var models resultModels
	if webResult {
		models = loadResultModels(m.models, result.AuthID)
	}
	var effects resultRegistryChanges
	var persistAuth *Auth
	var authSnapshot *Auth
	var imageQuotaEvidenceRefresh bool
	var errorRecord AuthErrorRecord
	if !result.Success && result.Error != nil {
		errorRecord = describeAuthError(result.Error)
		errorRecord.LastModel = boundedAuthErrorText(modelKey, 256)
	}
	now := time.Time{}
	staleDynamicModelResult := false
	var beforeDynamicModelResult *Auth
	finalizeAcceptedResultLocked := func(auth *Auth) {
		if auth == nil || staleDynamicModelResult {
			return
		}
		if result.Success && outcome.imageSuccessCount > 0 {
			effects.imageQuotaSuspendModels, imageQuotaEvidenceRefresh = projectChatGPTWebImageSuccess(auth, outcome.imageSuccessCount, outcome.imageSuccessModels, now)
		}
		persistAuth = auth
	}

	m.mu.Lock()
	// Provider is advisory on public results. If the installed credential
	// needs a catalog, read it outside the lock and recheck the instance.
	auth := m.credentials.get(result.AuthID)
	if !webResult && auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		m.mu.Unlock()
		models = loadResultModels(m.models, result.AuthID)
		m.mu.Lock()
		auth = m.credentials.get(result.AuthID)
	}
	if auth != nil && (authInstanceID == "" || authInstanceID == auth.instanceID) {
		now = time.Now()
		m.outcomes.recordErrorLocked(result.AuthID, errorRecord, now)

		if !auth.InferenceVerifiedAt.IsZero() && !result.Success && !outcome.availabilityNeutral && !isCredentialNeutralFailure(result.Error) {
			auth.InferenceVerifiedAt = time.Time{}
		}
		rules := m.requestCooldownRules(ctx)
		action := rules.classifyResultLocked(auth, outcome, models, modelNotFound)
		staleDynamicModelResult = action.stale
		if action.dynamic && !action.stale {
			beforeDynamicModelResult = auth.Clone()
		}
		effects = rules.updateResultAvailabilityLocked(auth, outcome, modelKey, now, models, action, observedUnauthorizedRetry)
		if action.removedWithAuthCooldown {
			delete(auth.ModelStates, modelKey)
			if len(auth.ModelStates) == 0 {
				auth.ModelStates = nil
			}
		}
		if beforeDynamicModelResult == nil {
			finalizeAcceptedResultLocked(auth)
		}
		m.credentials.updateResultCatalogLocked(auth, result.Success)
	}
	m.mu.Unlock()
	if beforeDynamicModelResult != nil {
		stillSupported := clientRegistrySupportsExecutionModel(m.models, result.AuthID, result.Model)
		m.mu.Lock()
		auth := m.credentials.get(result.AuthID)
		if auth != nil && auth.instanceID == authInstanceID {
			if !stillSupported {
				*auth = *beforeDynamicModelResult
				effects = resultRegistryChanges{imageQuotaSuspendModels: effects.imageQuotaSuspendModels}
				staleDynamicModelResult = true
			}
			finalizeAcceptedResultLocked(auth)
			m.credentials.updateResultCatalogLocked(auth, result.Success)
		}
		m.mu.Unlock()
	}
	if persistAuth != nil {
		authSnapshot = m.snapshotResultStateForPersistence(ctx, persistAuth.ID, asyncResultPersistence)
	}
	m.upsertCurrentResultAuthState(authSnapshot)

	stillCurrent := authInstanceID == "" || m.readCredentials().resultInstanceCurrent(result.AuthID, authInstanceID)
	if stillCurrent {
		effects.apply(m.modelStatus, result.AuthID, modelKey)
	}
	unlockResultMutation()
	// The hook runs without the per-credential mutation lock. Recheck the
	// instance after releasing it in case a replacement is already pending.
	if !stillCurrent || authInstanceID != "" && !m.readCredentials().resultInstanceCurrent(result.AuthID, authInstanceID) {
		return
	}
	if imageQuotaEvidenceRefresh {
		m.triggerChatGPTWebImageQuotaEvidenceRefresh(result.AuthID, authInstanceID)
	}
	m.hooks.snapshot().OnResult(ctx, result)
}
func (d *credentialDirectory) updateResultCatalogLocked(auth *Auth, success bool) {
	if success && d.resultCatalogCurrentLocked(auth) {
		// The quota timers depend on time and per-model state even if
		// neither of the two list projections changed.
		d.refreshChatGPTWebImageQuotaCheckLocked(auth, time.Now())
		return
	}
	d.updateManagementAuthCatalogLocked(auth)
}

// resultCatalogCurrentLocked avoids allocating another Auth and two maps
// for a successful request that only advances execution timestamps. Check the
// actual projections under m.mu, including edits made since request selection.
// Let the full catalog writer handle diagnostics and every uncertain case.
func (d *credentialDirectory) resultCatalogCurrentLocked(auth *Auth) bool {
	if auth.Status != StatusActive || auth.LastError != nil || auth.StatusMessage != "" || auth.Disabled || auth.Unavailable {
		return false
	}
	id := strings.TrimSpace(auth.ID)
	prev := d.indexes.management[id]
	if prev == nil || prev.Status != StatusActive || prev.LastError != nil || prev.StatusMessage != "" ||
		prev.Disabled || prev.Unavailable || prev.fillOrderRecord != auth.fillOrderRecord ||
		prev.ID != id || prev.Index != strings.TrimSpace(auth.Index) || prev.Provider != strings.TrimSpace(auth.Provider) ||
		prev.FileName != strings.TrimSpace(auth.FileName) || prev.Label != strings.TrimSpace(auth.Label) ||
		d.indexes.usage[id] != usageAuthInfoLocked(auth, auth.Index) {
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
			if plan := strings.TrimSpace(d.indexes.plans[id]); plan != "" {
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
