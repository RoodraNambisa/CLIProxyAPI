package auth

import (
	"context"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

type resultModels struct {
	execution map[string]struct{}
	images    []string
}

func (models resultModels) supports(model string) bool {
	_, ok := models.execution[canonicalModelKey(model)]
	return ok
}
func loadResultModels(authID string) resultModels {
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
	return resultModels{registeredExecutionModels, chatGPTWebImageModelIDs(registeredModels)}
}

// These effects are collected under the manager lock and published only
// after checking that this is still the same credential instance.
type resultRegistryChanges struct {
	resumeModel                    bool
	suspendReason                  string
	setModelQuota                  bool
	additionalSuccessModelsApplied []string
	imageQuotaSuspendModels        []string
}

func (changes *resultRegistryChanges) apply(authID, modelKey string) {
	if changes.resumeModel {
		registry.GetGlobalRegistry().ClearModelQuotaExceeded(authID, modelKey)
		registry.GetGlobalRegistry().ResumeClientModel(authID, modelKey)
	} else if changes.suspendReason != "" {
		if changes.setModelQuota {
			registry.GetGlobalRegistry().SetModelQuotaExceeded(authID, modelKey)
		}
		registry.GetGlobalRegistry().SuspendClientModel(authID, modelKey, changes.suspendReason)
	}
	for _, additionalModel := range changes.additionalSuccessModelsApplied {
		registry.GetGlobalRegistry().ClearModelQuotaExceeded(authID, additionalModel)
		registry.GetGlobalRegistry().ResumeClientModel(authID, additionalModel)
	}
	for _, imageModel := range changes.imageQuotaSuspendModels {
		registry.GetGlobalRegistry().SetModelQuotaExceeded(authID, imageModel)
		registry.GetGlobalRegistry().SuspendClientModel(authID, imageModel, "chatgpt_web_image_quota")
	}
}

func (m *Manager) resultInstanceCurrent(id, instance string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	current := m.auths[id]
	return current != nil && current.instanceID == instance && !m.sessionCleanupPendingLocked(id)
}

func (m *Manager) projectImageResult(ctx context.Context, outcome executionResult, asyncResultPersistence bool) bool {
	result, authInstanceID := outcome.Result, outcome.authInstanceID
	var authSnapshot, persistAuth *Auth
	var effects resultRegistryChanges
	newlyExhausted := false
	m.mu.Lock()
	if auth, ok := m.auths[result.AuthID]; ok && auth != nil &&
		(authInstanceID == "" || authInstanceID == auth.instanceID) {
		knownQuota := metadataInt(auth.Metadata["image_quota_remaining"]) != nil
		effects.imageQuotaSuspendModels, newlyExhausted = projectChatGPTWebImageSuccess(
			auth,
			outcome.imageSuccessCount,
			outcome.imageSuccessModels,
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

	if persistAuth == nil || authInstanceID != "" && !m.resultInstanceCurrent(result.AuthID, authInstanceID) {
		return false
	}
	effects.apply(result.AuthID, "")
	return newlyExhausted
}
