package management

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (op *webCredentialWork) prepareWebConversionSource(ctx context.Context, input chatGPTWebConversionInput) (*chatGPTWebConversionCommit, chatGPTWebMutationTaskResult) {
	manager := op.owner.manager
	result := chatGPTWebMutationTaskResult{SourceName: input.name, Status: "failed"}
	storage := op.credentialFiles
	source := storage.findManagedFileAuthWithManager(input.name, manager)
	if source == nil {
		if storage.findManagedAuthWithManager(input.name, manager) != nil {
			result.ErrorCategory = "source_not_managed"
			result.Error = "source credential is not backed by a managed auth file"
			result.HTTPStatus = http.StatusUnprocessableEntity
			return nil, result
		}
		result.ErrorCategory = "source_not_found"
		result.Error = "source credential does not exist"
		result.HTTPStatus = http.StatusNotFound
		return nil, result
	}
	if !input.matches(source) {
		return nil, changedChatGPTWebConversionSourceResult(result)
	}
	if strings.TrimSpace(source.Attributes[coreauth.SourceHashAttributeKey]) == "" {
		result.ErrorCategory = "source_not_managed"
		result.Error = "source credential has no managed source generation"
		result.HTTPStatus = http.StatusUnprocessableEntity
		return nil, result
	}
	if !strings.EqualFold(strings.TrimSpace(source.Provider), "codex") {
		result.ErrorCategory = "source_provider_invalid"
		result.Error = "source credential is not a Codex credential"
		result.HTTPStatus = http.StatusUnprocessableEntity
		return nil, result
	}
	if strings.EqualFold(stringValue(source.Metadata, "deletion_state"), "retained_for_dependents") {
		result.ErrorCategory = "source_pending_deletion"
		result.Error = "source credential is pending deletion"
		result.HTTPStatus = http.StatusConflict
		return nil, result
	}
	if chatGPTWebConversionSourceDisabled(source) {
		result.ErrorCategory = "source_disabled"
		result.Error = "source credential is disabled"
		result.HTTPStatus = http.StatusConflict
		return nil, result
	}
	identitySource := source.Clone()
	identitySource.Provider = chatgptwebauth.Provider
	sourceIdentity := coreauth.ChatGPTWebCredentialReferenceValue(identitySource)
	if sourceIdentity == "" || !coreauth.ChatGPTWebCredentialHasStrongIdentity(identitySource) {
		result.ErrorCategory = "source_identity_missing"
		result.Error = "source credential does not contain a stable account or subject identity"
		result.HTTPStatus = http.StatusUnprocessableEntity
		return nil, result
	}
	if !op.current() {
		return nil, changedChatGPTWebConversionSourceResult(result)
	}
	ctx = op.writeContext(ctx)
	source, errUID := ensureCodexCredentialUID(ctx, manager, source, sourceIdentity)
	if errUID != nil {
		return nil, failedChatGPTWebConversionSourceUpdate(result, errUID)
	}
	sourceUID := stringValue(source.Metadata, "credential_uid")
	sourceIdentity = coreauth.MergeChatGPTWebCredentialReferenceValues(sourceIdentity, codexSourceWebIdentity(source))
	accessToken := stringValue(source.Metadata, "access_token")
	expired := stringValue(source.Metadata, "expired")
	if accessToken == "" {
		result.ErrorCategory = "source_token_missing"
		result.Error = "source credential has no access token"
		result.HTTPStatus = http.StatusUnprocessableEntity
		return nil, result
	}
	if codexSourceTokenNeedsRefresh(accessToken, expired, time.Now()) {
		refreshed, errRefresh := manager.RefreshLinkedCodexSource(ctx, source.ID, sourceUID, accessToken, sourceIdentity)
		if errRefresh != nil {
			return nil, failedChatGPTWebConversionRefresh(result, errRefresh)
		}
		latestSource, exists := manager.GetByID(source.ID)
		if !exists || latestSource == nil || coreauth.ChatGPTWebCredentialUID(latestSource) != sourceUID ||
			!codexSourceWebIdentityMatches(sourceIdentity, latestSource) {
			return nil, changedChatGPTWebConversionSourceResult(result)
		}
		sourceIdentity = coreauth.MergeChatGPTWebCredentialReferenceValues(sourceIdentity, refreshed.Identity)
	}
	// Refresh may race another writer. Only carry the identity across the
	// lock boundary; read live metadata and file generation under the lock.
	return &chatGPTWebConversionCommit{sourceID: source.ID, sourceUID: sourceUID, identity: sourceIdentity}, result
}

func (commit *chatGPTWebConversionCommit) lockedSource(manager *coreauth.Manager, result chatGPTWebMutationTaskResult) (*coreauth.Auth, chatGPTWebMutationTaskResult) {
	source, exists := manager.GetByID(commit.sourceID)
	if !exists || source == nil || !strings.EqualFold(strings.TrimSpace(source.Provider), "codex") ||
		coreauth.ChatGPTWebCredentialUID(source) != commit.sourceUID || coreauth.ChatGPTWebAuthRetainedForDependents(source) ||
		chatGPTWebConversionSourceDisabled(source) || !codexSourceWebIdentityMatches(commit.identity, source) {
		return nil, changedChatGPTWebConversionSourceResult(result)
	}
	accessToken := stringValue(source.Metadata, "access_token")
	if accessToken == "" {
		result.ErrorCategory = "source_token_missing"
		result.Error = "source credential has no access token"
		result.HTTPStatus = http.StatusUnprocessableEntity
		return nil, result
	}
	commit.identity = coreauth.MergeChatGPTWebCredentialReferenceValues(commit.identity, codexSourceWebIdentity(source))
	email := chatgptwebauth.NormalizeEmail(stringValue(source.Metadata, "email"))
	if email == "" {
		temporary := &chatgptwebauth.Credential{AccessToken: accessToken}
		chatgptwebauth.PopulateCredentialIdentity(temporary)
		email = chatgptwebauth.NormalizeEmail(temporary.Email)
	}
	if email == "" {
		result.ErrorCategory = "source_identity_missing"
		result.Error = "source credential does not identify an email account"
		result.HTTPStatus = http.StatusUnprocessableEntity
		return nil, result
	}
	result.Email = email
	commit.generation = strings.TrimSpace(source.Attributes[coreauth.SourceHashAttributeKey])
	return source, result
}

func (commit *chatGPTWebConversionCommit) prepareTarget(ctx context.Context, manager *coreauth.Manager, source *coreauth.Auth, result chatGPTWebMutationTaskResult) chatGPTWebMutationTaskResult {
	sourceUID, sourceIdentity, email := commit.sourceUID, commit.identity, result.Email
	fileName := chatGPTWebCredentialFileName(email)
	linkedExisting, errLinkedExisting := findChatGPTWebAuthBySourceUID(ctx, manager, sourceUID)
	if errLinkedExisting != nil {
		if errors.Is(errLinkedExisting, errChatGPTWebCredentialMultiple) {
			result.ErrorCategory = "target_conflict"
			result.Error = "multiple linked Web credentials use the same Codex source"
			result.HTTPStatus = http.StatusConflict
			return result
		}
		return failedChatGPTWebMutationResult(result, errLinkedExisting)
	}
	emailExisting, errExisting := findExistingChatGPTWebAuth(ctx, manager, fileName, email)
	if errExisting != nil {
		if errors.Is(errExisting, errChatGPTWebCredentialIDOwned) || errors.Is(errExisting, errChatGPTWebCredentialMultiple) {
			result.ErrorCategory = "target_conflict"
			result.Error = "target credential conflicts with an existing account"
			result.HTTPStatus = http.StatusConflict
			return result
		}
		return failedChatGPTWebMutationResult(result, errExisting)
	}
	if linkedExisting != nil && emailExisting != nil && linkedExisting.ID != emailExisting.ID {
		result.ErrorCategory = "target_conflict"
		result.Error = "Codex source and Web account resolve to different credentials"
		result.HTTPStatus = http.StatusConflict
		return result
	}
	existing := linkedExisting
	if existing == nil {
		existing = emailExisting
	} else if strings.TrimSpace(existing.FileName) != "" {
		fileName = existing.FileName
	}
	targetEmail := email
	var current *chatgptwebauth.Credential
	if existing != nil {
		var errParse error
		current, errParse = chatgptwebauth.ParseCredential(existing.Metadata)
		if errParse != nil || current.RefreshStrategy != chatgptwebauth.RefreshStrategyCodexSource || current.SourceCredentialUID != sourceUID ||
			current.SourceIdentity != "" && !codexSourceWebIdentityMatches(current.SourceIdentity, source) ||
			current.SourceIdentity == "" && (current.SourceAuthID != source.ID || chatgptwebauth.NormalizeEmail(current.Email) != email) {
			result.ErrorCategory = "target_conflict"
			result.Error = "a native or differently linked Web credential already exists"
			result.HTTPStatus = http.StatusConflict
			return result
		}
		sourceIdentity = coreauth.MergeChatGPTWebCredentialReferenceValues(current.SourceIdentity, sourceIdentity)
		if currentEmail := chatgptwebauth.NormalizeEmail(current.Email); currentEmail != "" {
			targetEmail = currentEmail
		}
	}
	credential := &chatgptwebauth.Credential{
		Type:                chatgptwebauth.Provider,
		CredentialUID:       uuid.NewString(),
		CredentialMode:      chatgptwebauth.CredentialModeLinkedCodex,
		RefreshStrategy:     chatgptwebauth.RefreshStrategyCodexSource,
		SourceAuthID:        source.ID,
		SourceCredentialUID: sourceUID,
		SourceIdentity:      sourceIdentity,
		Email:               targetEmail,
		AccessToken:         stringValue(source.Metadata, "access_token"),
		Expired:             stringValue(source.Metadata, "expired"),
		Cookies:             []chatgptwebauth.Cookie{},
		Persona:             chatgptwebauth.DefaultPersona(),
		LifecycleState:      chatgptwebauth.LifecycleActive,
		LifecycleUpdatedAt:  time.Now().UTC().Format(time.RFC3339),
	}
	if current != nil {
		credential.CredentialUID = current.CredentialUID
		credential.Persona = current.Persona
		credential.DeviceID = current.DeviceID
		credential.SessionID = current.SessionID
		credential.Cookies = current.Cookies
	}
	if errIdentity := chatgptwebauth.EnsureCredentialRuntimeIDs(credential, chatgptwebauth.CredentialRuntimeIdentityReader(fileName, credential)); errIdentity != nil {
		result.ErrorCategory = "target_initialization_failed"
		result.Error = "failed to initialize Web credential identity"
		result.HTTPStatus = http.StatusInternalServerError
		return result
	}
	commit.credential, commit.existing, commit.fileName = credential, existing, fileName
	commit.identity = sourceIdentity
	return result
}
