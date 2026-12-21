package auth

import (
	"context"
	"time"
)

type resultModels struct {
	execution map[string]struct{}
	images    []string
}

func (models resultModels) supports(model string) bool {
	_, ok := models.execution[canonicalModelKey(model)]
	return ok
}
func loadResultModels(catalog clientModels, authID string) resultModels {
	registeredModels := catalog.GetModelsForClient(authID)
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

func (changes *resultRegistryChanges) apply(status modelUpdates, authID, modelKey string) {
	if changes.resumeModel {
		status.ClearModelQuotaExceeded(authID, modelKey)
		status.ResumeClientModel(authID, modelKey)
	} else if changes.suspendReason != "" {
		if changes.setModelQuota {
			status.SetModelQuotaExceeded(authID, modelKey)
		}
		status.SuspendClientModel(authID, modelKey, changes.suspendReason)
	}
	for _, additionalModel := range changes.additionalSuccessModelsApplied {
		status.ClearModelQuotaExceeded(authID, additionalModel)
		status.ResumeClientModel(authID, additionalModel)
	}
	for _, imageModel := range changes.imageQuotaSuspendModels {
		status.SetModelQuotaExceeded(authID, imageModel)
		status.SuspendClientModel(authID, imageModel, "chatgpt_web_image_quota")
	}
}

func (view credentialReader) resultInstanceCurrent(id, instance string) bool {
	view.guard.RLock()
	defer view.guard.RUnlock()
	current := view.directory.get(id)
	return current != nil && current.instanceID == instance && !view.directory.sessionCleanupPendingLocked(id)
}

func (m *Manager) projectImageResult(ctx context.Context, outcome executionResult, asyncResultPersistence bool) bool {
	result, authInstanceID := outcome.Result, outcome.authInstanceID
	var authSnapshot, persistAuth *Auth
	var effects resultRegistryChanges
	newlyExhausted := false
	m.mu.Lock()
	if auth, ok := m.credentials.lookup(result.AuthID); ok && auth != nil &&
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

	if persistAuth == nil || authInstanceID != "" && !m.readCredentials().resultInstanceCurrent(result.AuthID, authInstanceID) {
		return false
	}
	effects.apply(m.modelStatus, result.AuthID, "")
	return newlyExhausted
}
