package auth

import (
	"context"
	"reflect"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// UpdateRuntimeMetadataIfCurrent persists selected runtime metadata without
// replacing the current auth installation or notifying model-sync hooks.
func (m *Manager) UpdateRuntimeMetadataIfCurrent(ctx context.Context, expected *Auth, updates map[string]any) (*Auth, bool, error) {
	if len(updates) == 0 {
		return m.MutateRuntimeMetadataIfCurrent(ctx, expected, nil)
	}
	updated, applied, err := m.MutateRuntimeMetadataIfCurrent(ctx, expected, func(auth *Auth) {
		applyRuntimeMetadataUpdates(auth, updates)
	})
	if applied && err == nil && updated != nil {
		m.NotifyRegionConsumer(updated.ID)
	}
	return updated, applied, err
}

// MutateRuntimeMetadataIfCurrent persists runtime metadata changes without
// replacing the current auth installation or notifying model-sync hooks.
// mutate must only update Metadata and must not call back into Manager.
func (m *Manager) MutateRuntimeMetadataIfCurrent(ctx context.Context, expected *Auth, mutate func(*Auth)) (*Auth, bool, error) {
	return m.mutateRuntimeMetadataIfCurrent(ctx, expected, mutate, nil, "")
}

// MutateRuntimeMetadataAndClearModelCooldownIfCurrent atomically persists
// metadata changes and clears one reason-owned model cooldown.
func (m *Manager) MutateRuntimeMetadataAndClearModelCooldownIfCurrent(
	ctx context.Context,
	expected *Auth,
	model string,
	reason string,
	mutate func(*Auth),
) (*Auth, bool, error) {
	model = strings.TrimSpace(model)
	reason = strings.TrimSpace(reason)
	if model == "" || reason == "" {
		return m.MutateRuntimeMetadataIfCurrent(ctx, expected, mutate)
	}
	return m.MutateRuntimeMetadataAndClearModelCooldownsIfCurrent(ctx, expected, []string{model}, reason, mutate)
}

// MutateRuntimeMetadataAndClearModelCooldownsIfCurrent atomically persists
// metadata changes and clears matching reason-owned model cooldowns.
func (m *Manager) MutateRuntimeMetadataAndClearModelCooldownsIfCurrent(
	ctx context.Context,
	expected *Auth,
	models []string,
	reason string,
	mutate func(*Auth),
) (*Auth, bool, error) {
	reason = strings.TrimSpace(reason)
	normalizedModels := make([]string, 0, len(models))
	seen := make(map[string]struct{}, len(models))
	for _, model := range models {
		model = strings.TrimSpace(model)
		key := strings.ToLower(canonicalModelKey(model))
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		normalizedModels = append(normalizedModels, model)
	}
	if len(normalizedModels) == 0 || reason == "" {
		return m.MutateRuntimeMetadataIfCurrent(ctx, expected, mutate)
	}
	return m.mutateRuntimeMetadataIfCurrent(ctx, expected, mutate, normalizedModels, reason)
}

func (m *Manager) mutateRuntimeMetadataIfCurrent(
	ctx context.Context,
	expected *Auth,
	mutate func(*Auth),
	clearModels []string,
	clearReason string,
) (*Auth, bool, error) {
	if m == nil || expected == nil || strings.TrimSpace(expected.ID) == "" {
		return nil, false, nil
	}
	if mutate == nil && len(clearModels) == 0 {
		m.mu.RLock()
		current := m.credentials.get(expected.ID)
		if !runtimeMetadataMutationMatchesCurrent(current, expected) {
			m.mu.RUnlock()
			return nil, false, nil
		}
		snapshot := current.Clone()
		m.mu.RUnlock()
		return snapshot, true, nil
	}
	id := expected.ID
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, id, expected, false)
	if errDependency != nil {
		return nil, false, errDependency
	}
	ctx = lockedDependencyCtx
	defer unlockDependency()
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, id)
	if errLock != nil {
		return nil, false, errLock
	}
	defer unlockPersist()

	now := time.Now()
	imageModels := ChatGPTWebImageModelIDs(expected)
	modelKeys := make([]string, 0, len(clearModels))
	for _, model := range clearModels {
		modelKeys = append(modelKeys, canonicalModelKey(model))
	}

	m.mu.Lock()
	current := m.credentials.get(id)
	if !runtimeMetadataMutationMatchesCurrent(current, expected) {
		m.mu.Unlock()
		return nil, false, nil
	}
	candidate := current.Clone()
	clearObservationMatches := modelStatesObservationMatch(current, expected, modelKeys) &&
		imageCooldownObservationMatches(current, expected, clearReason)
	clearBaselines := make(map[string]*ModelState, len(modelKeys))
	if clearObservationMatches {
		for _, modelKey := range modelKeys {
			if baseline := cloneReasonOwnedModelState(candidate, modelKey, clearReason); baseline != nil {
				clearBaselines[modelKey] = baseline
			}
		}
	}
	if mutate != nil {
		previousLifecycle := candidate.LifecycleState()
		mutate(candidate)
		if candidate.LifecycleState() != previousLifecycle {
			applyLifecycleRuntimeState(candidate)
		}
		if clearObservationMatches {
			clearChatGPTWebImageRateLimitsAfterFreshQuotaForModels(candidate, now, imageModels)
		}
	}
	for modelKey := range clearBaselines {
		clearModelCooldownByReasonOnAuth(candidate, modelKey, clearReason, now)
	}
	expectedSourceHash := authSourceHash(current)
	m.mu.Unlock()

	persistCtx := ctx
	if expectedSourceHash != "" && m.SupportsSourceConditionalSave() {
		persistCtx = WithSourceHashSavePrecondition(persistCtx, expectedSourceHash)
	}
	saved, errPersist := m.writeCredentialStore(persistCtx, candidate, false)
	if errPersist != nil {
		return nil, false, errPersist
	}

	m.mu.Lock()
	if saved {
		m.credentials.savedLocked(id, candidate)
	}
	current = m.credentials.get(id)
	if !runtimeMetadataMutationMatchesCurrent(current, expected) {
		m.mu.Unlock()
		return nil, false, nil
	}
	// The store write ran outside the manager lock. A newer observation
	// may have arrived without changing the installation or model states.
	if clearObservationMatches && !imageCooldownObservationMatches(current, expected, clearReason) {
		clearObservationMatches = false
		clearBaselines = nil
	}
	installed := current.Clone()
	var clearedFreshImageRateLimits []string
	if mutate != nil {
		previousLifecycle := installed.LifecycleState()
		mutate(installed)
		if installed.LifecycleState() != previousLifecycle {
			applyLifecycleRuntimeState(installed)
		}
		if clearObservationMatches {
			clearedFreshImageRateLimits = clearChatGPTWebImageRateLimitsAfterFreshQuotaForModels(installed, now, imageModels)
		}
	}
	clearedModels := make([]string, 0, len(clearBaselines))
	for index, modelKey := range modelKeys {
		clearBaseline := clearBaselines[modelKey]
		if clearBaseline == nil || !reasonOwnedModelStateMatches(installed, modelKey, clearReason, clearBaseline) {
			continue
		}
		if clearModelCooldownByReasonOnAuth(installed, modelKey, clearReason, now) {
			clearedModels = append(clearedModels, clearModels[index])
		}
	}
	if persistedHash := authSourceHash(candidate); persistedHash != "" {
		if installed.Attributes == nil {
			installed.Attributes = make(map[string]string)
		}
		installed.Attributes[SourceHashAttributeKey] = persistedHash
	}
	installed.routingMetadataVersion++
	m.installAuthLocked(id, installed)
	// Metadata can change eligibility, expiry, websocket support or plan
	// limits without changing the installation ID. Publish the new state
	// before unlocking and keep the caller's copy independent of the index.
	snapshot := installed.Clone()
	if m.scheduler != nil {
		m.scheduler.upsertAuthState(installed.Clone())
	}
	m.mu.Unlock()
	if len(clearedModels) > 0 || len(clearedFreshImageRateLimits) > 0 {
		m.syncCooldownStatus(id)
	}
	for _, model := range clearedModels {
		m.modelStatus.ClearModelQuotaExceeded(id, model)
		m.modelStatus.ResumeClientModel(id, model)
	}
	for _, model := range clearedFreshImageRateLimits {
		m.modelStatus.ClearModelQuotaExceeded(id, model)
		m.modelStatus.ResumeClientModel(id, model)
	}
	return snapshot, true, nil
}

// Profile and quota updates can merge independently. A stale quota callback
// may leave the candidate unchanged, so model state alone cannot authorize
// clearing its quota cooldown.
func imageCooldownObservationMatches(current, expected *Auth, reason string) bool {
	if reason != "chatgpt_web_image_quota" || !strings.EqualFold(strings.TrimSpace(expected.Provider), chatgptwebauth.Provider) {
		return true
	}
	for _, field := range []string{"image_quota_remaining", "quota_state", "image_quota_reset_at", "quota_updated_at", "quota_stale", "quota_last_error"} {
		if !reflect.DeepEqual(current.Metadata[field], expected.Metadata[field]) {
			return false
		}
	}
	return true
}

func modelStatesObservationMatch(current, expected *Auth, modelKeys []string) bool {
	for _, modelKey := range modelKeys {
		if !modelStateObservationMatches(current, expected, modelKey) {
			return false
		}
	}
	return true
}

func modelStateObservationMatches(current, expected *Auth, modelKey string) bool {
	return reflect.DeepEqual(
		cloneModelStateByKey(current, modelKey),
		cloneModelStateByKey(expected, modelKey),
	)
}

func cloneModelStateByKey(auth *Auth, modelKey string) *ModelState {
	if auth == nil || modelKey == "" {
		return nil
	}
	for stateModel, state := range auth.ModelStates {
		if state != nil && canonicalModelKey(stateModel) == modelKey {
			return state.Clone()
		}
	}
	return nil
}

func cloneReasonOwnedModelState(auth *Auth, modelKey, reason string) *ModelState {
	if auth == nil || modelKey == "" || reason == "" {
		return nil
	}
	for stateModel, state := range auth.ModelStates {
		if state == nil || canonicalModelKey(stateModel) != modelKey ||
			!strings.EqualFold(strings.TrimSpace(state.Quota.Reason), reason) {
			continue
		}
		cloned := *state
		if state.LastError != nil {
			cloned.LastError = cloneError(state.LastError)
		}
		return &cloned
	}
	return nil
}

func reasonOwnedModelStateMatches(auth *Auth, modelKey, reason string, expected *ModelState) bool {
	if expected == nil {
		return false
	}
	current := cloneReasonOwnedModelState(auth, modelKey, reason)
	return current != nil && reflect.DeepEqual(current, expected)
}

func applyRuntimeMetadataUpdates(auth *Auth, updates map[string]any) {
	if auth == nil || len(updates) == 0 {
		return
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any, len(updates))
	}
	for key, value := range updates {
		auth.Metadata[key] = value
	}
}

func requestPreparationMatchesCurrent(current, expected *Auth) bool {
	if current == nil || expected == nil || current.ID != expected.ID {
		return false
	}
	if current.instanceID == "" || current.instanceID != expected.instanceID || current.instanceState != expected.instanceState {
		return false
	}
	if current.installationID != expected.installationID {
		return false
	}
	expectedHash := authSourceHash(expected)
	currentHash := authSourceHash(current)
	if expectedHash != "" || currentHash != "" {
		return expectedHash != "" && expectedHash == currentHash
	}
	return true
}

func preparedRequestAuthMatchesCurrent(current, expected *Auth, allowRuntimeMetadataChanges bool) bool {
	if !allowRuntimeMetadataChanges {
		return requestPreparationMatchesCurrent(current, expected)
	}
	if !runtimeMetadataMutationMatchesCurrent(current, expected) ||
		!isNativeChatGPTWebCredentialAuth(current) ||
		!isNativeChatGPTWebCredentialAuth(expected) ||
		!chatGPTWebReloginRuntimeMetadataMatches(expected, current) {
		return false
	}
	expectedUID := chatGPTWebIdentityMetadataString(expected.Metadata, chatGPTWebCredentialUIDKey)
	currentUID := chatGPTWebIdentityMetadataString(current.Metadata, chatGPTWebCredentialUIDKey)
	return expectedUID == currentUID
}

func chatGPTWebReloginRuntimeMetadataMatches(expected, current *Auth) bool {
	if expected == nil || current == nil {
		return false
	}
	for key, value := range expected.Attributes {
		if key == SourceHashAttributeKey {
			continue
		}
		currentValue, ok := current.Attributes[key]
		if !ok || currentValue != value {
			return false
		}
	}
	for key := range current.Attributes {
		if key == SourceHashAttributeKey {
			continue
		}
		if _, ok := expected.Attributes[key]; !ok {
			return false
		}
	}
	expectedCredential, errExpected := chatgptwebauth.ParseCredential(expected.Metadata)
	currentCredential, errCurrent := chatgptwebauth.ParseCredential(current.Metadata)
	if errExpected != nil || errCurrent != nil {
		return false
	}
	if !chatGPTWebReloginRuntimeIdentityCompatible(expectedCredential, currentCredential) {
		return false
	}
	expectedComparable := *expectedCredential
	currentComparable := *currentCredential
	clearChatGPTWebReloginRuntimeCredentialMetadata(&expectedComparable)
	clearChatGPTWebReloginRuntimeCredentialMetadata(&currentComparable)
	if !reflect.DeepEqual(expectedComparable, currentComparable) {
		return false
	}
	knownMetadata := make(map[string]struct{})
	for _, credential := range []*chatgptwebauth.Credential{expectedCredential, currentCredential} {
		metadata := make(map[string]any)
		credential.ApplyToMetadata(metadata)
		for key := range metadata {
			knownMetadata[key] = struct{}{}
		}
	}
	return authMetadataMatchesExceptKeys(expected.Metadata, current.Metadata, knownMetadata)
}

func chatGPTWebReloginRuntimeIdentityCompatible(expected, current *chatgptwebauth.Credential) bool {
	if expected == nil || current == nil {
		return false
	}
	for _, values := range [][2]string{
		{expected.AccountID, current.AccountID},
		{expected.UserID, current.UserID},
	} {
		expectedValue := strings.TrimSpace(values[0])
		currentValue := strings.TrimSpace(values[1])
		if expectedValue != "" && currentValue != "" && expectedValue != currentValue {
			return false
		}
	}
	return true
}

func clearChatGPTWebReloginRuntimeCredentialMetadata(credential *chatgptwebauth.Credential) {
	if credential == nil {
		return
	}
	credential.Cookies = nil
	credential.SessionToken = ""
	credential.Persona = chatgptwebauth.Persona{}
	credential.DeviceID = ""
	credential.SessionID = ""
	credential.AccountID = ""
	credential.UserID = ""
	credential.PlanType = ""
	credential.ProfileUpdatedAt = ""
	credential.ImageQuotaRemaining = nil
	credential.ImageQuotaResetAt = ""
	credential.QuotaState = ""
	credential.QuotaUpdatedAt = ""
	credential.QuotaStale = false
	credential.QuotaLastError = ""
	if credential.WebAuthn != nil {
		webAuthn := *credential.WebAuthn
		webAuthn.Transports = append([]string(nil), credential.WebAuthn.Transports...)
		credential.WebAuthn = &webAuthn
		credential.WebAuthn.SignCount = 0
		credential.WebAuthn.LastUsedAt = ""
	}
	if credential.AdvancedAccountSecurity != nil {
		credential.AdvancedAccountSecurity = chatgptwebauth.CloneAdvancedAccountSecurityCredential(credential.AdvancedAccountSecurity)
		for index := range credential.AdvancedAccountSecurity.Passkeys {
			credential.AdvancedAccountSecurity.Passkeys[index].Credential.SignCount = 0
			credential.AdvancedAccountSecurity.Passkeys[index].Credential.LastUsedAt = ""
		}
	}
}

func authMetadataMatchesExceptKeys(expected, current map[string]any, ignored map[string]struct{}) bool {
	for key, value := range expected {
		if _, skip := ignored[key]; skip {
			continue
		}
		currentValue, ok := current[key]
		if !ok || !reflect.DeepEqual(currentValue, value) {
			return false
		}
	}
	for key := range current {
		if _, skip := ignored[key]; skip {
			continue
		}
		if _, ok := expected[key]; !ok {
			return false
		}
	}
	return true
}

func agentIdentityTaskAlreadyAdvanced(current, expected *Auth) bool {
	if current == nil || expected == nil || current.ID != expected.ID {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(current.Provider), "codex") ||
		!strings.EqualFold(strings.TrimSpace(expected.Provider), "codex") {
		return false
	}
	if current.Metadata == nil || expected.Metadata == nil ||
		!strings.EqualFold(authMetadataString(current, "auth_mode"), "agentIdentity") ||
		!strings.EqualFold(authMetadataString(expected, "auth_mode"), "agentIdentity") {
		return false
	}
	currentRuntimeID := authMetadataString(current, "agent_runtime_id")
	expectedRuntimeID := authMetadataString(expected, "agent_runtime_id")
	currentPrivateKey := authMetadataString(current, "agent_private_key")
	expectedPrivateKey := authMetadataString(expected, "agent_private_key")
	if currentRuntimeID == "" || currentRuntimeID != expectedRuntimeID ||
		currentPrivateKey == "" || currentPrivateKey != expectedPrivateKey {
		return false
	}
	currentTaskID := authMetadataString(current, "task_id")
	expectedTaskID := authMetadataString(expected, "task_id")
	return currentTaskID != "" && currentTaskID != expectedTaskID
}

func runtimeMetadataMutationMatchesCurrent(current, expected *Auth) bool {
	if current == nil || expected == nil || current.ID != expected.ID {
		return false
	}
	if current.instanceID == "" || current.instanceID != expected.instanceID || current.instanceState != expected.instanceState {
		return false
	}
	return current.installationID == expected.installationID
}

func carryForwardPreparedAuthRuntimeState(current, next *Auth) {
	if current == nil || next == nil {
		return
	}
	next.Index = current.Index
	next.indexAssigned = current.indexAssigned
	next.Status = current.Status
	next.StatusMessage = current.StatusMessage
	next.Disabled = current.Disabled
	next.Unavailable = current.Unavailable
	next.Quota = current.Quota
	next.LastError = cloneError(current.LastError)
	next.CreatedAt = current.CreatedAt
	next.UpdatedAt = current.UpdatedAt
	next.LastRefreshedAt = current.LastRefreshedAt
	next.LastRefreshedAt = next.refreshTime()
	next.NextRefreshAfter = current.NextRefreshAfter
	next.NextRetryAfter = current.NextRetryAfter
	next.CooldownScope = current.CooldownScope
	next.fixedCooldown = current.fixedCooldown
	next.ModelStates = cloneAuthModelStates(current.ModelStates)
	next.Runtime = current.Runtime
	applyLifecycleRuntimeState(next)
}
