package auth

import (
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

const chatGPTWebImageModel = chatgptwebauth.ImageModel

const (
	chatGPTWebQuotaClaimLimit        = 128
	chatGPTWebQuotaTriggerRetryDelay = 30 * time.Second
)

type chatGPTWebImageQuotaCheck struct {
	authID     string
	instanceID string
	dueAt      time.Time
	generation uint64
}

type chatGPTWebImageQuotaCheckHeap []chatGPTWebImageQuotaCheck

func (h chatGPTWebImageQuotaCheckHeap) Len() int { return len(h) }

func (h chatGPTWebImageQuotaCheckHeap) Less(i, j int) bool {
	if h[i].dueAt.Equal(h[j].dueAt) {
		return h[i].authID < h[j].authID
	}
	return h[i].dueAt.Before(h[j].dueAt)
}

func (h chatGPTWebImageQuotaCheckHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *chatGPTWebImageQuotaCheckHeap) Push(value any) {
	*h = append(*h, value.(chatGPTWebImageQuotaCheck))
}

func (h *chatGPTWebImageQuotaCheckHeap) Pop() any {
	old := *h
	last := len(old) - 1
	value := old[last]
	old[last] = chatGPTWebImageQuotaCheck{}
	*h = old[:last]
	return value
}

type chatGPTWebImageCapabilityState struct {
	blocked            bool
	confirmedExhausted bool
	rateLimited        bool
	modelCooldown      bool
	refreshDue         bool
	refreshInFlight    bool
	nextRetryAt        time.Time
}

type chatGPTWebImageCapabilityCandidate struct {
	authID     string
	capability chatGPTWebImageCapabilityState
}

type chatGPTWebImageModelStateEntry struct {
	model string
	state *ModelState
}

type chatGPTWebAccountInfoRuntimeStateReader interface {
	AccountInfoAuthState(string) chatgptwebauth.AccountInfoAuthRuntimeState
}

type chatGPTWebAccountInfoAutomaticRefreshTrigger interface {
	TriggerAutomaticAccountInfoRefresh(string) bool
}

type chatGPTWebAccountInfoQuotaEvidenceRefreshTrigger interface {
	TriggerImageQuotaEvidenceAccountInfoRefresh(string, string) bool
}

type chatGPTWebImageQuotaExhaustedError struct {
	resetAt        time.Time
	now            time.Time
	refreshPending bool
}

type chatGPTWebImageRateLimitError struct {
	cooldown   *modelCooldownError
	retryKnown bool
}

func newChatGPTWebImageRateLimitError(retryAt, now time.Time) *chatGPTWebImageRateLimitError {
	return &chatGPTWebImageRateLimitError{
		cooldown: newModelCooldownErrorUntil(
			chatGPTWebImageModel,
			chatgptwebauth.Provider,
			retryAt,
			now,
		),
		retryKnown: retryAt.After(now),
	}
}

func (e *chatGPTWebImageRateLimitError) Error() string {
	return e.cooldown.Error()
}

func (e *chatGPTWebImageRateLimitError) StatusCode() int {
	return e.cooldown.StatusCode()
}

func (e *chatGPTWebImageRateLimitError) Headers() http.Header {
	headers := e.cooldown.Headers()
	if !e.retryKnown {
		headers.Del("Retry-After")
	}
	return headers
}

func (e *chatGPTWebImageRateLimitError) RetryAfter() *time.Duration {
	if e == nil || e.cooldown == nil || !e.retryKnown {
		return nil
	}
	retryAfter := e.cooldown.resetIn
	return &retryAfter
}

func chatGPTWebImageQuotaRefreshPendingError(err error) bool {
	var rateLimitErr *chatGPTWebImageRateLimitError
	if errors.As(err, &rateLimitErr) &&
		rateLimitErr != nil &&
		!rateLimitErr.retryKnown {
		return true
	}
	var quotaErr *chatGPTWebImageQuotaExhaustedError
	return errors.As(err, &quotaErr) &&
		quotaErr != nil &&
		quotaErr.refreshPending
}

func newChatGPTWebImageQuotaExhaustedError(resetAt, now time.Time) *chatGPTWebImageQuotaExhaustedError {
	if now.IsZero() {
		now = time.Now()
	}
	return &chatGPTWebImageQuotaExhaustedError{resetAt: resetAt, now: now}
}

func (e *chatGPTWebImageQuotaExhaustedError) Error() string {
	errorBody := map[string]any{
		"code":    "image_quota_exhausted",
		"message": "All ChatGPT Web image-capable credentials have exhausted their image quota",
		"model":   chatGPTWebImageModel,
	}
	if resetSeconds := e.resetSeconds(); resetSeconds > 0 {
		errorBody["reset_seconds"] = resetSeconds
	}
	payload, errMarshal := json.Marshal(map[string]any{"error": errorBody})
	if errMarshal != nil {
		return `{"error":{"code":"image_quota_exhausted","message":"All ChatGPT Web image-capable credentials have exhausted their image quota"}}`
	}
	return string(payload)
}

func (e *chatGPTWebImageQuotaExhaustedError) StatusCode() int {
	return http.StatusTooManyRequests
}

func (e *chatGPTWebImageQuotaExhaustedError) Headers() http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	if resetSeconds := e.resetSeconds(); resetSeconds > 0 {
		headers.Set("Retry-After", strconv.Itoa(resetSeconds))
	}
	return headers
}

func (e *chatGPTWebImageQuotaExhaustedError) RetryAfter() *time.Duration {
	if e == nil || e.resetAt.IsZero() || !e.resetAt.After(e.now) {
		return nil
	}
	retryAfter := e.resetAt.Sub(e.now)
	return &retryAfter
}

func (e *chatGPTWebImageQuotaExhaustedError) resetSeconds() int {
	if e == nil || e.resetAt.IsZero() || !e.resetAt.After(e.now) {
		return 0
	}
	return int(math.Ceil(e.resetAt.Sub(e.now).Seconds()))
}

func chatGPTWebImageQuotaExhausted(auth *Auth) (bool, time.Time) {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") || auth.Metadata == nil {
		return false, time.Time{}
	}
	state := chatgptwebauth.NormalizeQuotaState(
		chatgptwebauth.QuotaState(strings.ToLower(strings.TrimSpace(metadataString(auth.Metadata["quota_state"])))),
		metadataInt(auth.Metadata["image_quota_remaining"]),
	)
	if state != chatgptwebauth.QuotaStateExhausted {
		return false, time.Time{}
	}
	return true, metadataTime(auth.Metadata["image_quota_reset_at"])
}

func chatGPTWebImageCapabilityUnavailable(auth *Auth, now time.Time) (bool, time.Time) {
	state := chatGPTWebImageCapabilityStateForAuth(auth, now)
	return state.blocked, state.nextRetryAt
}

// ChatGPTWebImageCapabilityUnavailable reports whether ChatGPT Web image
// generation is blocked independently of the credential's text capability.
func ChatGPTWebImageCapabilityUnavailable(auth *Auth, now time.Time) (bool, time.Time) {
	return chatGPTWebImageCapabilityUnavailable(auth, now)
}

// ChatGPTWebImageModelIDs returns the registered image capability model IDs
// followed by the canonical upstream model used by image tool results.
func ChatGPTWebImageModelIDs(auth *Auth) []string {
	if auth == nil {
		return chatGPTWebImageModelIDs(nil)
	}
	return chatGPTWebImageModelIDs(registry.GetGlobalRegistry().GetModelsForClient(auth.ID))
}

func chatGPTWebImageModelIDs(registeredModels []*registry.ModelInfo) []string {
	models := make([]string, 0, 2)
	seen := make(map[string]struct{}, 2)
	add := func(model string) {
		model = strings.TrimSpace(model)
		key := strings.ToLower(canonicalModelKey(model))
		if key == "" {
			return
		}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		models = append(models, model)
	}
	for _, info := range registeredModels {
		if info != nil && info.Type == registry.OpenAIImageModelType {
			add(info.ID)
		}
	}
	add(chatGPTWebImageModel)
	return models
}

func projectChatGPTWebImageSuccess(auth *Auth, count int64, imageModels []string, now time.Time) ([]string, bool) {
	if auth == nil ||
		count <= 0 ||
		!strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) ||
		auth.Metadata == nil {
		return nil, false
	}
	remaining := metadataInt(auth.Metadata["image_quota_remaining"])
	if remaining == nil {
		return nil, false
	}
	if *remaining <= 0 {
		auth.Metadata["quota_state"] = string(chatgptwebauth.QuotaStateExhausted)
		return nil, false
	}
	nextRemaining := int64(*remaining)
	if nextRemaining < count {
		nextRemaining = 0
	} else {
		nextRemaining -= count
	}
	auth.Metadata["image_quota_remaining"] = int(nextRemaining)
	if nextRemaining > 0 {
		auth.Metadata["quota_state"] = string(chatgptwebauth.QuotaStateAvailable)
		return nil, false
	}
	return projectChatGPTWebImageQuotaExhausted(auth, imageModels, now), *remaining > 0
}

func projectChatGPTWebImageQuotaExhausted(auth *Auth, imageModels []string, now time.Time) []string {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return nil
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	remaining := metadataInt(auth.Metadata["image_quota_remaining"])
	if remaining == nil || *remaining > 0 {
		auth.Metadata["image_quota_remaining"] = 0
	}
	auth.Metadata["quota_state"] = string(chatgptwebauth.QuotaStateExhausted)
	resetAt := metadataTime(auth.Metadata["image_quota_reset_at"])
	if !resetAt.After(now) {
		resetAt = time.Time{}
	}
	for _, model := range imageModels {
		state := ensureModelState(auth, model)
		state.Status = StatusActive
		state.StatusMessage = ""
		state.Unavailable = true
		state.LastError = nil
		state.UpdatedAt = now
		state.NextRetryAfter = resetAt
		state.Quota = QuotaState{
			Exceeded:      true,
			Reason:        "chatgpt_web_image_quota",
			NextRecoverAt: resetAt,
		}
	}
	updateAggregatedAvailability(auth, now)
	return imageModels
}

func chatGPTWebImageModelStateEntries(auth *Auth) []chatGPTWebImageModelStateEntry {
	return chatGPTWebImageModelStateEntriesForModels(auth, ChatGPTWebImageModelIDs(auth))
}

func chatGPTWebImageModelStateEntriesForModels(auth *Auth, imageModels []string) []chatGPTWebImageModelStateEntry {
	if auth == nil || len(auth.ModelStates) == 0 {
		return nil
	}
	entries := make([]chatGPTWebImageModelStateEntry, 0, len(imageModels))
	seen := make(map[string]struct{}, len(imageModels))
	for _, target := range imageModels {
		targetKey := canonicalModelKey(target)
		for stateModel, state := range auth.ModelStates {
			stateKey := canonicalModelKey(stateModel)
			if state == nil || !strings.EqualFold(stateKey, targetKey) {
				continue
			}
			dedupeKey := strings.ToLower(stateKey)
			if _, ok := seen[dedupeKey]; ok {
				break
			}
			seen[dedupeKey] = struct{}{}
			entries = append(entries, chatGPTWebImageModelStateEntry{model: stateModel, state: state})
			break
		}
	}
	return entries
}

func chatGPTWebImageModelProjection(auth *Auth, model string) bool {
	if auth == nil {
		return false
	}
	return chatGPTWebImageModelProjectionForModels(auth, model, ChatGPTWebImageModelIDs(auth))
}

func chatGPTWebImageModelProjectionForModels(auth *Auth, model string, imageModels []string) bool {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return false
	}
	modelKey := canonicalModelKey(model)
	for _, imageModel := range imageModels {
		if strings.EqualFold(modelKey, canonicalModelKey(imageModel)) {
			return true
		}
	}
	return false
}

func chatGPTWebImageCapabilityStateForAuth(auth *Auth, now time.Time) chatGPTWebImageCapabilityState {
	return chatGPTWebImageCapabilityStateForAuthWithModels(auth, now, ChatGPTWebImageModelIDs(auth))
}

func chatGPTWebImageCapabilityStateForAuthWithModels(auth *Auth, now time.Time, imageModels []string) chatGPTWebImageCapabilityState {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return chatGPTWebImageCapabilityState{}
	}
	exhausted, resetAt := chatGPTWebImageQuotaExhausted(auth)
	capability := chatGPTWebImageCapabilityState{
		blocked:            exhausted,
		confirmedExhausted: exhausted,
		nextRetryAt:        futureTime(resetAt, now),
	}
	refreshDue := capability.blocked && capability.nextRetryAt.IsZero()
	for _, entry := range chatGPTWebImageModelStateEntriesForModels(auth, imageModels) {
		modelState := entry.state
		reason := strings.ToLower(strings.TrimSpace(modelState.Quota.Reason))
		quotaRetryAt := modelState.Quota.NextRecoverAt
		if quotaRetryAt.IsZero() {
			quotaRetryAt = modelState.NextRetryAfter
		}
		retryAt := laterTime(modelState.NextRetryAfter, quotaRetryAt)
		if modelState.Quota.Exceeded && reason == "chatgpt_web_image_quota" {
			capability.blocked = true
			capability.confirmedExhausted = true
			capability.nextRetryAt = laterTime(capability.nextRetryAt, futureTime(retryAt, now))
			if !retryAt.After(now) {
				refreshDue = true
			}
			continue
		}
		if exhausted {
			capability.nextRetryAt = laterTime(capability.nextRetryAt, futureTime(retryAt, now))
			continue
		}
		if modelState.Status == StatusDisabled {
			capability.blocked = true
			capability.modelCooldown = true
			continue
		}
		if modelState.Quota.Exceeded && reason == "quota" {
			capability.rateLimited = true
			if retryAt.After(now) {
				capability.blocked = true
				capability.nextRetryAt = laterTime(capability.nextRetryAt, retryAt)
				continue
			}
			refreshAfter := laterTime(quotaRetryAt, modelState.UpdatedAt)
			if !chatGPTWebImageQuotaConfirmedAvailableAfter(auth, refreshAfter) {
				capability.blocked = true
				refreshDue = true
			}
			continue
		}
		if modelState.Unavailable && modelState.NextRetryAfter.After(now) {
			capability.blocked = true
			capability.modelCooldown = true
			capability.nextRetryAt = laterTime(capability.nextRetryAt, modelState.NextRetryAfter)
		}
	}
	capability.refreshDue = refreshDue && capability.nextRetryAt.IsZero()
	return capability
}

func chatGPTWebImageCapabilityWithRuntimeState(
	capability chatGPTWebImageCapabilityState,
	runtimeState chatgptwebauth.AccountInfoAuthRuntimeState,
	now time.Time,
) chatGPTWebImageCapabilityState {
	if !capability.blocked ||
		(!capability.confirmedExhausted && (!capability.rateLimited || !capability.refreshDue)) {
		return capability
	}
	if runtimeState.Refreshing {
		capability.refreshInFlight = true
		capability.refreshDue = false
	}
	if runtimeState.NextRefreshAt.After(now) {
		capability.nextRetryAt = laterTime(capability.nextRetryAt, runtimeState.NextRefreshAt)
		capability.refreshDue = false
	}
	return capability
}

func chatGPTWebImageQuotaConfirmedAvailableAfter(auth *Auth, after time.Time) bool {
	if auth == nil || auth.Metadata == nil {
		return false
	}
	if !strings.EqualFold(
		strings.TrimSpace(metadataString(auth.Metadata["quota_state"])),
		string(chatgptwebauth.QuotaStateAvailable),
	) {
		return false
	}
	stale, staleKnown := auth.Metadata["quota_stale"].(bool)
	if !staleKnown || stale {
		return false
	}
	updatedAt := metadataTime(auth.Metadata["quota_updated_at"])
	return updatedAt.After(after)
}

func clearChatGPTWebImageRateLimitsAfterFreshQuota(auth *Auth, now time.Time) []string {
	return clearChatGPTWebImageRateLimitsAfterFreshQuotaForModels(auth, now, ChatGPTWebImageModelIDs(auth))
}

func clearChatGPTWebImageRateLimitsAfterFreshQuotaForModels(auth *Auth, now time.Time, imageModels []string) []string {
	var cleared []string
	for _, entry := range chatGPTWebImageModelStateEntriesForModels(auth, imageModels) {
		state := entry.state
		if !state.Quota.Exceeded || !strings.EqualFold(strings.TrimSpace(state.Quota.Reason), "quota") {
			continue
		}
		refreshAfter := laterTime(state.Quota.NextRecoverAt, state.UpdatedAt)
		if !chatGPTWebImageQuotaConfirmedAvailableAfter(auth, refreshAfter) {
			continue
		}
		if clearModelCooldownByReasonOnAuth(auth, canonicalModelKey(entry.model), "quota", now) {
			cleared = append(cleared, entry.model)
		}
	}
	return cleared
}

func chatGPTWebImageQuotaOwnedModelState(auth *Auth, model string, state *ModelState) bool {
	return chatGPTWebImageQuotaOwnedModelStateForModels(auth, model, state, ChatGPTWebImageModelIDs(auth))
}

func chatGPTWebImageQuotaOwnedModelStateForModels(auth *Auth, model string, state *ModelState, imageModels []string) bool {
	return chatGPTWebImageModelProjectionForModels(auth, model, imageModels) &&
		state != nil &&
		state.Quota.Exceeded &&
		strings.EqualFold(strings.TrimSpace(state.Quota.Reason), "chatgpt_web_image_quota")
}

func chatGPTWebImageQuotaBlocksModel(auth *Auth, model string, now time.Time) (bool, time.Time) {
	// Other providers have no Web image capability. Avoid copying every
	// registered model before performing the same provider check in projection.
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return false, time.Time{}
	}
	imageModels := ChatGPTWebImageModelIDs(auth)
	if !chatGPTWebImageModelProjectionForModels(auth, model, imageModels) {
		return false, time.Time{}
	}
	state := chatGPTWebImageCapabilityStateForAuthWithModels(auth, now, imageModels)
	return state.blocked, state.nextRetryAt
}

func futureTime(value, now time.Time) time.Time {
	if value.After(now) {
		return value
	}
	return time.Time{}
}

func laterTime(first, second time.Time) time.Time {
	if second.After(first) {
		return second
	}
	return first
}

func chatGPTWebImageQuotaRefreshDueAt(auth *Auth, now time.Time) (time.Time, bool) {
	if auth == nil ||
		!strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) ||
		auth.Disabled ||
		!auth.LifecycleSelectable() {
		return time.Time{}, false
	}
	if now.IsZero() {
		now = time.Now()
	}

	blocked := false
	dueAt := time.Time{}
	if exhausted, resetAt := chatGPTWebImageQuotaExhausted(auth); exhausted {
		blocked = true
		dueAt = laterTime(dueAt, futureTime(resetAt, now))
	}
	for model, state := range auth.ModelStates {
		if state == nil || !state.Quota.Exceeded {
			continue
		}
		reason := strings.ToLower(strings.TrimSpace(state.Quota.Reason))
		if reason != "chatgpt_web_image_quota" && reason != "quota" {
			continue
		}
		modelKey := strings.ToLower(canonicalModelKey(model))
		if reason == "quota" &&
			modelKey != strings.ToLower(canonicalModelKey(chatGPTWebImageModel)) &&
			!strings.Contains(modelKey, "image") {
			continue
		}
		retryAt := laterTime(state.NextRetryAfter, state.Quota.NextRecoverAt)
		if reason == "quota" &&
			!retryAt.After(now) &&
			chatGPTWebImageQuotaConfirmedAvailableAfter(auth, laterTime(state.Quota.NextRecoverAt, state.UpdatedAt)) {
			continue
		}
		blocked = true
		dueAt = laterTime(dueAt, futureTime(retryAt, now))
	}
	if !blocked {
		return time.Time{}, false
	}
	if dueAt.IsZero() {
		dueAt = now
	}
	return dueAt, true
}
