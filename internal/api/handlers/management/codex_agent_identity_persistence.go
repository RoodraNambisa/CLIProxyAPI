package management

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (op *identityConversion) persistCodexAgentIdentity(ctx context.Context, source *coreauth.Auth, baseMetadata map[string]any, credential codexauth.AgentIdentityCredential) (*coreauth.Auth, bool, error) {
	manager := op.owner.manager
	if manager == nil {
		return nil, false, errors.New("core auth manager unavailable")
	}
	if !op.current() {
		return nil, false, errAgentIdentitySourceChanged
	}
	if source != nil {
		baseMetadata = mergeAgentIdentityOperationalMetadata(source.Metadata, baseMetadata)
	}
	metadata := mergeAgentIdentityOperationalMetadata(baseMetadata, codexauth.AgentIdentityMetadata(credential))
	if source != nil {
		updated, errUpdate := op.persistCodexAuthModeUpdate(ctx, source, metadata)
		return updated, false, errUpdate
	}
	fileName := agentIdentityCredentialFileName(credential)
	files := op.credentialFiles
	path, _, errPath := files.resolveManagedAuthFilePath(fileName)
	if errPath != nil {
		return nil, false, errPath
	}
	authID := files.authIDForPath(path)
	if authID == "" {
		authID = fileName
	}
	disabled, _ := metadata["disabled"].(bool)
	status := coreauth.StatusActive
	if disabled {
		status = coreauth.StatusDisabled
	}
	auth := &coreauth.Auth{
		ID:         authID,
		Provider:   "codex",
		FileName:   fileName,
		Label:      credential.Email,
		Status:     status,
		Disabled:   disabled,
		Attributes: map[string]string{"path": path, "source": path, "plan_type": credential.PlanType},
		Metadata:   metadata,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}
	coreauth.ApplyCustomHeadersFromMetadata(auth)
	if !op.current() {
		return nil, false, errAgentIdentitySourceChanged
	}
	installed, errRegister := manager.RegisterIfAbsent(op.writeContext(ctx), auth)
	if credentialOwnerChanged(errRegister) {
		return nil, false, errAgentIdentitySourceChanged
	}
	if errors.Is(errRegister, coreauth.ErrAuthAlreadyExists) {
		conflict, exists := manager.GetByID(auth.ID)
		if exists && conflict != nil && strings.EqualFold(strings.TrimSpace(conflict.Provider), "codex") && strings.EqualFold(agentIdentityAccountKey(conflict.Metadata), agentIdentityAccountKey(metadata)) {
			merged := mergeAgentIdentityOperationalMetadata(conflict.Metadata, metadata)
			updated, errUpdate := op.persistCodexAuthModeUpdate(ctx, conflict, merged)
			return updated, false, errUpdate
		}
		return nil, false, errors.New("target credential name is already in use")
	}
	if errRegister != nil {
		return nil, false, errRegister
	}
	if installed == nil {
		return nil, false, errors.New("Agent Identity registration returned no auth")
	}
	return installed, true, nil
}

func (op *identityConversion) persistCodexAuthModeUpdate(ctx context.Context, expected *coreauth.Auth, metadata map[string]any) (*coreauth.Auth, error) {
	manager := op.owner.manager
	if manager == nil || expected == nil {
		return nil, errAgentIdentitySourceChanged
	}
	if errCurrent := op.verifyAgentIdentitySourceCurrent(expected); errCurrent != nil {
		return nil, errCurrent
	}
	target := expected.Clone()
	target.Provider = "codex"
	target.Metadata = cloneStringAnyMap(metadata)
	target.Label = firstNonEmptyValue(stringValue(metadata, "email"), target.Label)
	target.Unavailable = false
	target.LastError = nil
	target.StatusMessage = ""
	target.NextRetryAfter = time.Time{}
	target.Quota = coreauth.QuotaState{}
	target.ModelStates = nil
	if target.Disabled {
		target.Status = coreauth.StatusDisabled
	} else {
		target.Status = coreauth.StatusActive
	}
	if target.Attributes == nil {
		target.Attributes = make(map[string]string)
	}
	target.Attributes["plan_type"] = codexauth.EffectivePlanType(metadata)
	coreauth.ApplyCustomHeadersFromMetadata(target)
	if !op.current() {
		return nil, errAgentIdentitySourceChanged
	}
	updateCtx := coreauth.WithForceRuntimeReplacement(coreauth.WithSkipStateCarryForward(op.writeContext(ctx)))
	updated, ok, errUpdate := manager.UpdateIfCurrent(updateCtx, expected, target)
	if credentialOwnerChanged(errUpdate) {
		return nil, errAgentIdentitySourceChanged
	}
	if errUpdate != nil {
		return nil, errUpdate
	}
	if !ok || updated == nil {
		return nil, errAgentIdentitySourceChanged
	}
	return updated, nil
}

func (op *identityConversion) verifyAgentIdentitySourceCurrent(expected *coreauth.Auth) error {
	manager := op.owner.manager
	if manager == nil || expected == nil || !op.current() {
		return errAgentIdentitySourceChanged
	}
	current, exists := manager.GetByID(expected.ID)
	if !exists || !agentIdentitySourceMatches(expected, current) {
		return errAgentIdentitySourceChanged
	}
	expectedHash := strings.TrimSpace(expected.Attributes[coreauth.SourceHashAttributeKey])
	if expectedHash == "" {
		return errAgentIdentitySourceChanged
	}
	data, _, _, errRead := op.credentialFiles.readManagedAuthFile(expected.FileName)
	if errRead != nil || !coreauth.SourceHashMatchesBytes(expectedHash, data) {
		return errAgentIdentitySourceChanged
	}
	return nil
}

func agentIdentitySourceMatches(expected, current *coreauth.Auth) bool {
	if expected == nil || current == nil || expected.ID != current.ID || !strings.EqualFold(strings.TrimSpace(current.Provider), "codex") {
		return false
	}
	expectedHash := strings.TrimSpace(expected.Attributes[coreauth.SourceHashAttributeKey])
	currentHash := strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey])
	return expectedHash != "" && expectedHash == currentHash
}

func agentIdentityAccountKey(metadata map[string]any) string {
	if accountID := strings.TrimSpace(stringValue(metadata, "chatgpt_account_id")); accountID != "" {
		return accountID
	}
	accessToken := firstNonEmptyValue(stringValue(metadata, "access_token"), stringValue(metadata, "accessToken"))
	if accessToken != "" {
		if identity, err := codexauth.ParseAccessTokenIdentity(accessToken); err == nil {
			if accountID := strings.TrimSpace(firstNonEmptyValue(identity.ChatGPTAccountID, identity.AccountID)); accountID != "" {
				return accountID
			}
		}
	}
	return strings.TrimSpace(codexauth.EffectiveChatGPTAccountID(metadata))
}

func findUniqueManagedCodexAuthByAccount(manager *coreauth.Manager, accountID string) (*coreauth.Auth, error) {
	if manager == nil || strings.TrimSpace(accountID) == "" {
		return nil, nil
	}
	var match *coreauth.Auth
	for _, candidate := range manager.AuthsForProviders("codex") {
		if candidate == nil || !strings.EqualFold(strings.TrimSpace(candidate.Provider), "codex") ||
			strings.TrimSpace(candidate.Attributes[coreauth.SourceHashAttributeKey]) == "" ||
			!strings.EqualFold(agentIdentityAccountKey(candidate.Metadata), accountID) {
			continue
		}
		if match != nil && match.ID != candidate.ID {
			return nil, errors.New("multiple managed Codex credentials match this account; use names to select the target credential")
		}
		match = candidate
	}
	return match, nil
}

func mergeAgentIdentityOperationalMetadata(existing, identity map[string]any) map[string]any {
	merged := make(map[string]any, len(existing)+len(identity))
	for key, value := range existing {
		merged[key] = value
	}
	for key, value := range identity {
		merged[key] = value
	}
	return merged
}

func mergeAgentIdentitySourceMetadata(identity *codexauth.AccessTokenIdentity, metadata map[string]any) {
	if identity == nil {
		return
	}
	if identity.AccountID == "" {
		identity.AccountID = strings.TrimSpace(stringValue(metadata, "account_id"))
	}
	if identity.ChatGPTAccountID == "" {
		identity.ChatGPTAccountID = strings.TrimSpace(stringValue(metadata, "chatgpt_account_id"))
		if identity.ChatGPTAccountID == "" {
			identity.ChatGPTAccountID = identity.AccountID
		}
	}
	if identity.ChatGPTUserID == "" {
		identity.ChatGPTUserID = strings.TrimSpace(stringValue(metadata, "chatgpt_user_id"))
	}
	if identity.Email == "" {
		identity.Email = strings.TrimSpace(stringValue(metadata, "email"))
	}
	if identity.PlanType == "" {
		identity.PlanType = codexauth.EffectivePlanType(metadata)
	}
	if identity.WorkspaceID == "" {
		identity.WorkspaceID = strings.TrimSpace(stringValue(metadata, "workspace_id"))
	}
	if !identity.ChatGPTAccountIsFedRAMP {
		identity.ChatGPTAccountIsFedRAMP = codexauth.ChatGPTAccountIsFedRAMP(metadata)
	}
}

func validateAgentIdentityConversionIdentity(identity codexauth.AccessTokenIdentity) error {
	for key, value := range map[string]string{
		"account_id":         identity.AccountID,
		"chatgpt_account_id": identity.ChatGPTAccountID,
		"chatgpt_user_id":    identity.ChatGPTUserID,
		"email":              identity.Email,
		"plan_type":          identity.PlanType,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("access token does not contain %s", key)
		}
	}
	return nil
}

func agentIdentityCredentialFileName(credential codexauth.AgentIdentityCredential) string {
	accountID := strings.TrimSpace(credential.ChatGPTAccountID)
	if accountID == "" {
		accountID = strings.TrimSpace(credential.AccountID)
	}
	sum := sha256.Sum256([]byte(accountID))
	accountHash := hex.EncodeToString(sum[:6])
	return "codex-" + accountHash + ".json"
}
