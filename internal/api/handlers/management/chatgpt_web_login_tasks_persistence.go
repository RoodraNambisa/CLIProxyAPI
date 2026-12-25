package management

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func chatGPTWebManagementLoginProxySnapshot(executor chatGPTWebManagementExecutor) (chatgptwebauth.LoginProxyConfig, bool) {
	state, ok := executor.(chatGPTWebLoginProxyState)
	if !ok {
		return chatgptwebauth.LoginProxyConfig{}, false
	}
	return state.LoginProxySnapshot(), true
}

func chatGPTWebManagementErrorDiagnostics(err error) (string, int) {
	authError, ok := chatgptwebauth.AsAuthError(err)
	if !ok {
		return "", 0
	}
	return strings.TrimSpace(authError.FailureStage), max(0, authError.Attempts)
}

func chatGPTWebManagementUpstreamHTTPStatus(err error) int {
	authError, ok := chatgptwebauth.AsAuthError(err)
	if !ok {
		return 0
	}
	status := authError.StatusCode
	if status == 0 {
		status = authError.Status
	}
	if status < 400 || status > 599 {
		return 0
	}
	return status
}

func (op *credentialOperation) persistChatGPTWebLoginCredential(ctx context.Context, fileName string, credential *chatgptwebauth.Credential, existing *coreauth.Auth, loginErr error) (*coreauth.Auth, error) {
	return op.persistChatGPTWebCredential(ctx, fileName, credential, existing, loginErr, false)
}

func (op *credentialOperation) persistChatGPTWebCredential(ctx context.Context, fileName string, credential *chatgptwebauth.Credential, existing *coreauth.Auth, loginErr error, refreshAware bool) (*coreauth.Auth, error) {
	unlockDependency, errDependencyLock := op.resources.dependencies.lock(ctx)
	if errDependencyLock != nil {
		return nil, errDependencyLock
	}
	installed, oldSourceUID, errPersist := op.persistChatGPTWebCredentialLocked(ctx, fileName, credential, existing, loginErr, refreshAware)
	unlockDependency()
	if errPersist == nil && oldSourceUID != "" && credential != nil && credential.RefreshStrategy != chatgptwebauth.RefreshStrategyCodexSource {
		op.cleanupRetainedCodexSource(ctx, oldSourceUID)
	}
	return installed, errPersist
}

func (op *credentialOperation) persistChatGPTWebCredentialLocked(ctx context.Context, fileName string, credential *chatgptwebauth.Credential, existing *coreauth.Auth, loginErr error, refreshAware bool) (*coreauth.Auth, string, error) {
	manager := op.owner.manager
	if credential == nil {
		return nil, "", errors.New("chatgpt web credential is nil")
	}
	if manager == nil {
		return nil, "", errors.New("core auth manager unavailable")
	}
	if !op.current() {
		return nil, "", errCredentialOwnerChanged
	}
	ctx = op.writeContext(ctx)
	excludedID := ""
	if existing != nil {
		excludedID = existing.ID
	}
	owner, errOwner := chatGPTWebStrongIdentityOwner(ctx, manager, credential, excludedID)
	if errOwner != nil {
		return nil, "", errOwner
	}
	if owner != nil {
		return nil, "", errChatGPTWebCredentialIdentityOwned
	}
	identityChanged := false
	if existing != nil {
		candidate := existing.Clone()
		candidate.Metadata = cloneStringAnyMap(existing.Metadata)
		credential.ApplyToMetadata(candidate.Metadata)
		identityChanged = coreauth.ChatGPTWebCredentialIdentityChanged(existing, candidate)
		if refreshAware {
			identityChanged = coreauth.ChatGPTWebCredentialRefreshIdentityChanged(existing, candidate)
		}
	}
	if identityChanged {
		credential.CredentialUID = ""
	}
	if strings.TrimSpace(credential.CredentialUID) == "" && existing != nil && !identityChanged {
		if current, errParse := chatgptwebauth.ParseCredential(existing.Metadata); errParse == nil {
			credential.CredentialUID = strings.TrimSpace(current.CredentialUID)
		}
	}
	if strings.TrimSpace(credential.CredentialUID) == "" {
		credential.CredentialUID = uuid.NewString()
	}
	oldSourceUID := linkedSourceUID(existing)
	now := time.Now().UTC()
	lifecycleState := string(chatgptwebauth.SafeLifecycleState(string(credential.LifecycleState)))
	lifecycleReason := chatgptwebauth.SafeLifecycleReason(credential.LifecycleReason)
	if existing != nil {
		record := existing.Clone()
		if record.Metadata == nil {
			record.Metadata = make(map[string]any)
		}
		if loginErr == nil {
			credential.ApplyToMetadata(record.Metadata)
		} else {
			record.Metadata["lifecycle_state"] = lifecycleState
			record.Metadata["lifecycle_reason"] = lifecycleReason
			record.Metadata["lifecycle_updated_at"] = credential.LifecycleUpdatedAt
		}
		if record.Disabled {
			record.Status = coreauth.StatusDisabled
		} else {
			record.Status = coreauth.RuntimeStatusForLifecycle(lifecycleState)
		}
		record.StatusMessage = lifecycleReason
		record.UpdatedAt = now
		var (
			installed *coreauth.Auth
			current   bool
			errUpdate error
		)
		if !op.current() {
			return nil, "", errCredentialOwnerChanged
		}
		if _, runtimeExists := manager.GetByID(existing.ID); !runtimeExists {
			installed, current, errUpdate = manager.UpdatePersistedIfCurrentSourceHash(ctx, existing, record)
		} else if refreshAware {
			installed, current, errUpdate = manager.UpdateRefreshedIfCurrent(ctx, existing, record)
		} else {
			installed, current, errUpdate = manager.UpdateIfCurrent(ctx, existing, record)
		}
		if errUpdate != nil {
			return nil, "", errUpdate
		}
		if !current {
			return nil, "", errChatGPTWebCredentialChanged
		}
		return installed, oldSourceUID, nil
	}

	metadata := make(map[string]any)
	credential.ApplyToMetadata(metadata)
	record := &coreauth.Auth{
		ID:            fileName,
		Provider:      chatgptwebauth.Provider,
		FileName:      fileName,
		Label:         strings.TrimSpace(credential.Email),
		Metadata:      metadata,
		Status:        coreauth.RuntimeStatusForLifecycle(lifecycleState),
		StatusMessage: lifecycleReason,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if hook := op.hooks.postAuth; hook != nil {
		if errHook := hook(ctx, record); errHook != nil {
			return nil, "", fmt.Errorf("post-auth hook failed: %w", errHook)
		}
	}
	if !op.current() {
		return nil, "", errCredentialOwnerChanged
	}
	installed, errRegister := manager.RegisterIfAbsent(ctx, record)
	return installed, "", errRegister
}

func findExistingChatGPTWebAuth(ctx context.Context, manager *coreauth.Manager, fileName, email string) (*coreauth.Auth, error) {
	if manager == nil {
		return nil, nil
	}
	email = normalizeChatGPTWebLoginEmail(email)
	if candidate, ok := manager.GetByID(fileName); ok && candidate != nil {
		if !strings.EqualFold(strings.TrimSpace(candidate.Provider), chatgptwebauth.Provider) {
			return nil, fmt.Errorf("%w: another provider", errChatGPTWebCredentialIDOwned)
		}
		if normalizeChatGPTWebLoginEmail(authEmail(candidate)) != email {
			return nil, fmt.Errorf("%w: another chatgpt web account", errChatGPTWebCredentialIDOwned)
		}
		return candidate, nil
	}
	if persisted, complete := manager.PersistedAuthByID(fileName); persisted != nil {
		if !strings.EqualFold(strings.TrimSpace(persisted.Provider), chatgptwebauth.Provider) {
			return nil, fmt.Errorf("%w: another provider", errChatGPTWebCredentialIDOwned)
		}
		if normalizeChatGPTWebLoginEmail(authEmail(persisted)) != email {
			return nil, fmt.Errorf("%w: another chatgpt web account", errChatGPTWebCredentialIDOwned)
		}
		return persisted, nil
	} else if !complete {
		if _, errSnapshot := manager.PersistedAuthSnapshot(ctx); errSnapshot != nil {
			return nil, fmt.Errorf("%w: %w", errChatGPTWebCredentialLookup, errSnapshot)
		}
		if persisted, _ = manager.PersistedAuthByID(fileName); persisted != nil {
			if !strings.EqualFold(strings.TrimSpace(persisted.Provider), chatgptwebauth.Provider) {
				return nil, fmt.Errorf("%w: another provider", errChatGPTWebCredentialIDOwned)
			}
			if normalizeChatGPTWebLoginEmail(authEmail(persisted)) != email {
				return nil, fmt.Errorf("%w: another chatgpt web account", errChatGPTWebCredentialIDOwned)
			}
			return persisted, nil
		}
	}
	auths, complete := manager.ChatGPTWebAuthsByEmail(email)
	if !complete {
		var errList error
		auths, errList = manager.CompleteAuthSnapshot(ctx)
		if errList != nil {
			return nil, fmt.Errorf("%w: %w", errChatGPTWebCredentialLookup, errList)
		}
	}
	var match *coreauth.Auth
	for _, candidate := range auths {
		if candidate == nil || !strings.EqualFold(strings.TrimSpace(candidate.Provider), chatgptwebauth.Provider) || normalizeChatGPTWebLoginEmail(authEmail(candidate)) != email {
			continue
		}
		if match != nil && match.ID != candidate.ID {
			return nil, errChatGPTWebCredentialMultiple
		}
		match = candidate
	}
	return match, nil
}

func findNamedChatGPTWebAuth(ctx context.Context, manager *coreauth.Manager, fileName, email string) (*coreauth.Auth, error) {
	if manager == nil {
		return nil, nil
	}
	if candidate, ok := manager.GetByID(fileName); ok && candidate != nil {
		if !strings.EqualFold(strings.TrimSpace(candidate.Provider), chatgptwebauth.Provider) {
			return nil, fmt.Errorf("%w: another provider", errChatGPTWebCredentialIDOwned)
		}
		if normalizeChatGPTWebLoginEmail(authEmail(candidate)) != normalizeChatGPTWebLoginEmail(email) {
			return nil, fmt.Errorf("%w: another chatgpt web account", errChatGPTWebCredentialIDOwned)
		}
		return candidate, nil
	}
	candidate, complete := manager.PersistedAuthByID(fileName)
	if !complete {
		if _, errSnapshot := manager.PersistedAuthSnapshot(ctx); errSnapshot != nil {
			return nil, fmt.Errorf("%w: %w", errChatGPTWebCredentialLookup, errSnapshot)
		}
		candidate, _ = manager.PersistedAuthByID(fileName)
	}
	if candidate != nil {
		if !strings.EqualFold(strings.TrimSpace(candidate.Provider), chatgptwebauth.Provider) {
			return nil, fmt.Errorf("%w: another provider", errChatGPTWebCredentialIDOwned)
		}
		if normalizeChatGPTWebLoginEmail(authEmail(candidate)) != normalizeChatGPTWebLoginEmail(email) {
			return nil, fmt.Errorf("%w: another chatgpt web account", errChatGPTWebCredentialIDOwned)
		}
		return candidate, nil
	}
	return nil, nil
}

func chatGPTWebStrongIdentityOwner(ctx context.Context, manager *coreauth.Manager, credential *chatgptwebauth.Credential, excludedID string) (*coreauth.Auth, error) {
	if manager == nil || credential == nil {
		return nil, nil
	}
	metadata := make(map[string]any)
	credential.ApplyToMetadata(metadata)
	incoming := &coreauth.Auth{Provider: chatgptwebauth.Provider, Metadata: metadata}
	if !coreauth.ChatGPTWebCredentialHasStrongIdentity(incoming) {
		return nil, nil
	}
	conflicts, complete := manager.ChatGPTWebIdentityConflicts(incoming, excludedID)
	if !complete {
		auths, errSnapshot := manager.CompleteAuthSnapshot(ctx)
		if errSnapshot != nil {
			return nil, fmt.Errorf("%w: %w", errChatGPTWebCredentialLookup, errSnapshot)
		}
		reference := coreauth.NewChatGPTWebCredentialReference(incoming)
		for _, candidate := range auths {
			if candidate != nil && candidate.ID != excludedID &&
				strings.EqualFold(strings.TrimSpace(candidate.Provider), chatgptwebauth.Provider) &&
				coreauth.ChatGPTWebCredentialHasStrongIdentity(candidate) && reference.Matches(candidate) {
				return candidate, nil
			}
		}
		return nil, nil
	}
	for _, candidate := range conflicts {
		if coreauth.ChatGPTWebCredentialHasStrongIdentity(candidate) {
			return candidate, nil
		}
	}
	return nil, nil
}

func shouldPersistChatGPTWebLoginCredential(credential *chatgptwebauth.Credential, errLogin error) bool {
	if credential == nil || chatgptwebauth.IsLoginInfrastructureError(errLogin) {
		return false
	}
	if errLogin == nil {
		return credential.LifecycleState == chatgptwebauth.LifecycleActive
	}
	switch credential.LifecycleState {
	case chatgptwebauth.LifecycleDead, chatgptwebauth.LifecycleInteractionRequired, chatgptwebauth.LifecycleReauthRequired:
		return true
	default:
		return false
	}
}

func chatGPTWebCredentialFileName(email string) string {
	return chatgptwebauth.CredentialFileName(email)
}

func canceledChatGPTWebLoginTaskResult(input chatGPTWebLoginInput) chatGPTWebLoginTaskResult {
	return chatGPTWebLoginTaskResult{
		Line:          input.Line,
		Email:         input.Email,
		Status:        chatGPTWebLoginResultCanceled,
		ErrorCategory: "canceled",
		Error:         "login canceled",
	}
}
