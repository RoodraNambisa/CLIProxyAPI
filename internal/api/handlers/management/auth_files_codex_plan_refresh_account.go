package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"time"

	internalcodex "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (d credentialDiagnostics) refreshSingleCodexPlanType(ctx context.Context, target planRefreshTarget) codexPlanTypeRefreshResult {
	manager := d.manager
	result := codexPlanTypeRefreshResult{Name: target.name, AuthID: target.id, revision: target.revision}
	current, ok := manager.GetByID(target.id)
	if !ok || target.revision == "" || target.revision != current.ManagementEditRevision() || !d.bound() {
		result.Status = codexPlanTypeRefreshStatusSkipped
		result.Error = errCodexPlanTypeRefreshCredentialChanged.Error()
		result.ErrorCategory = "credential_changed"
		return result
	}
	if !isCodexPlanTypeRefreshEligibleAuth(current) {
		result.Status = codexPlanTypeRefreshStatusSkipped
		result.Error = "credential is no longer eligible"
		return result
	}
	d.selectAuth(current)
	ctx = d.writeContext(ctx)
	auth := current
	expected := current.Clone()
	// A controlled refresh may fill missing identity fields. Advance the
	// expected owner only from the installed result, never an ID lookup.
	advance := func(installed *coreauth.Auth) {
		expected = installed.Clone()
		d.selectAuth(expected)
		result.revision = expected.ManagementEditRevision()
	}
	result.PlanTypeBefore = effectiveCodexPlanType(auth)
	retired, errRetired := d.authBackedByRetiredGeminiCLIFile(auth)
	if errRetired != nil {
		result.Status = codexPlanTypeRefreshStatusFailed
		result.Error = "unable to verify auth file"
		return result
	}
	if retired {
		result.Status = codexPlanTypeRefreshStatusFailed
		result.Error = errGeminiCLIAuthGone.Error()
		return result
	}

	accountID := internalcodex.EffectiveRequestAccountID(auth.Metadata)
	if accountID == "" {
		result.Status = codexPlanTypeRefreshStatusSkipped
		result.Error = "account_id not found"
		return result
	}
	resolvedAuth, errProxy := manager.ResolveProxyAuth(ctx, auth)
	if errProxy != nil {
		result.Status = codexPlanTypeRefreshStatusFailed
		result.Error = "proxy unavailable"
		return result
	}
	auth = resolvedAuth
	isAgentIdentity := internalcodex.IsAgentIdentityMetadata(auth.Metadata)
	if isAgentIdentity {
		prepared, errPrepare := d.prepareCodexAgentIdentityForPlanRefresh(ctx, auth, nil)
		if errPrepare != nil {
			result.Status = codexPlanTypeRefreshStatusFailed
			result.Error = fmt.Sprintf("prepare Agent Identity: %v", errPrepare)
			result.categorize(errPrepare)
			return result
		}
		auth = prepared
		advance(prepared)
		accountID = firstNonEmptyValue(internalcodex.EffectiveRequestAccountID(auth.Metadata), accountID)
	}

	accessToken := codexAccessTokenFromMetadata(auth.Metadata)
	refreshToken := codexRefreshTokenFromMetadata(auth.Metadata)

	if !isAgentIdentity && accessToken == "" && refreshToken != "" {
		var refreshErr error
		auth, refreshErr = refreshCodexPlanTypeAuth(ctx, manager, auth)
		if refreshErr != nil {
			result.Status = codexPlanTypeRefreshStatusSkipped
			result.Error = "access token refresh failed"
			result.categorize(refreshErr)
			return result
		}
		advance(auth)
		accountID = firstNonEmptyValue(internalcodex.EffectiveRequestAccountID(auth.Metadata), accountID)
		accessToken = codexAccessTokenFromMetadata(auth.Metadata)
	}
	if accessToken == "" && !isAgentIdentity {
		result.Status = codexPlanTypeRefreshStatusSkipped
		result.Error = "access_token not found"
		return result
	}

	planType, statusCode, err := d.fetchCodexUsagePlanType(ctx, auth, accessToken, accountID)
	if isAgentIdentity && internalcodex.IsAgentTaskUnauthorizedError(err) {
		recovered, errRecover := d.prepareCodexAgentIdentityForPlanRefresh(ctx, auth, err)
		if errRecover != nil {
			result.Status = codexPlanTypeRefreshStatusFailed
			result.HTTPStatus = statusCode
			result.Error = fmt.Sprintf("recover Agent Identity task: %v", errRecover)
			result.categorize(errRecover)
			return result
		}
		auth = recovered
		advance(recovered)
		planType, statusCode, err = d.fetchCodexUsagePlanType(ctx, auth, "", accountID)
	}
	if !isAgentIdentity && (statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden) && refreshToken != "" {
		auth, err = refreshCodexPlanTypeAuth(ctx, manager, auth)
		if err != nil {
			result.Status = codexPlanTypeRefreshStatusFailed
			result.HTTPStatus = statusCode
			result.Error = "usage request unauthorized and refresh failed"
			result.categorize(err)
			return result
		}
		advance(auth)
		accountID = firstNonEmptyValue(internalcodex.EffectiveRequestAccountID(auth.Metadata), accountID)
		accessToken = codexAccessTokenFromMetadata(auth.Metadata)
		planType, statusCode, err = d.fetchCodexUsagePlanType(ctx, auth, accessToken, accountID)
	}
	if err != nil {
		result.Status = codexPlanTypeRefreshStatusFailed
		result.HTTPStatus = statusCode
		result.Error = err.Error()
		result.categorize(err)
		return result
	}

	result.HTTPStatus = statusCode
	result.PlanTypeAfter = planType
	// Finish the conditional durable commit after provider success even if shutdown has started.
	if err = d.persistCodexPlanTypeRefreshAuth(context.WithoutCancel(ctx), expected, auth, planType, accountID, false); err != nil {
		result.Status = codexPlanTypeRefreshStatusFailed
		result.Error = fmt.Sprintf("persist auth: %v", err)
		result.categorize(err)
		return result
	}

	if strings.EqualFold(strings.TrimSpace(result.PlanTypeBefore), strings.TrimSpace(planType)) {
		result.Status = codexPlanTypeRefreshStatusUnchanged
		return result
	}
	result.Status = codexPlanTypeRefreshStatusUpdated
	return result
}

func (result *codexPlanTypeRefreshResult) categorize(err error) {
	if errors.Is(err, errCodexPlanTypeRefreshCredentialChanged) || errors.Is(err, coreauth.ErrVerificationConflict) || credentialSelectionChanged(err) {
		result.ErrorCategory = "credential_changed"
	}
}

func refreshCodexPlanTypeAuth(parent context.Context, manager *coreauth.Manager, auth *coreauth.Auth) (*coreauth.Auth, error) {
	if manager == nil {
		return auth, fmt.Errorf("core auth manager unavailable")
	}
	ctx, cancel := context.WithTimeout(parent, defaultAPICallTimeout)
	defer cancel()
	// Commit any rotation before fetching usage. A failed usage request must
	// neither discard the new grant nor race another credential refresh.
	installed, err := manager.RefreshOAuthIfCurrent(ctx, auth)
	if err != nil {
		return nil, err
	}
	return manager.ResolveProxyAuth(ctx, installed)
}

func (d credentialDiagnostics) prepareCodexAgentIdentityForPlanRefresh(parent context.Context, auth *coreauth.Auth, unauthorized error) (*coreauth.Auth, error) {
	manager := d.manager
	if manager == nil || auth == nil {
		return auth, errors.New("core auth manager unavailable")
	}
	executor, ok := manager.Executor("codex")
	if !ok || executor == nil {
		return auth, errors.New("Codex executor unavailable")
	}
	ctx, cancel := context.WithTimeout(parent, defaultAPICallTimeout)
	defer cancel()
	release, errLock := manager.LockCredentialRefresh(ctx, auth.ID)
	if errLock != nil {
		return auth, errLock
	}
	defer release()
	current, exists := manager.GetByID(auth.ID)
	if !exists || current == nil || !d.current() {
		return auth, errCodexPlanTypeRefreshCredentialChanged
	}
	if !sameCodexAgentIdentitySigningMaterial(current, auth) {
		return auth, errCodexPlanTypeRefreshCredentialChanged
	}
	if unauthorized != nil && codexAgentIdentityTaskAdvanced(current, auth) {
		resolved, errResolve := manager.ResolveProxyAuth(ctx, current)
		return resolved, errResolve
	}
	var updated *coreauth.Auth
	var errPrepare error
	if unauthorized == nil {
		preparer, supported := executor.(coreauth.RequestAuthPreparer)
		if !supported || !preparer.ShouldPrepareRequestAuth(current) {
			resolved, errResolve := manager.ResolveProxyAuth(ctx, current)
			return resolved, errResolve
		}
		updated, errPrepare = preparer.PrepareRequestAuth(ctx, current.Clone())
	} else {
		recoverer, supported := executor.(coreauth.UnauthorizedAuthRecoverer)
		if !supported || !recoverer.ShouldRecoverUnauthorized(current, unauthorized) {
			return auth, unauthorized
		}
		updated, errPrepare = recoverer.RecoverUnauthorized(ctx, current.Clone())
	}
	if errPrepare != nil {
		return auth, errPrepare
	}
	if !d.current() {
		return auth, errCodexPlanTypeRefreshCredentialChanged
	}
	installed, applied, errUpdate := manager.UpdateIfCurrent(ctx, current, updated)
	if errUpdate != nil {
		return auth, errUpdate
	}
	if !applied || installed == nil {
		return auth, errCodexPlanTypeRefreshCredentialChanged
	}
	if unauthorized != nil {
		if closer, supported := executor.(coreauth.AuthExecutionSessionCloser); supported {
			closer.CloseAuthExecutionSessions(installed.ID, "agent_task_rotated")
		}
	}
	resolved, errResolve := manager.ResolveProxyAuth(ctx, installed)
	if errResolve != nil {
		return installed, errResolve
	}
	return resolved, nil
}

func sameCodexAgentIdentitySigningMaterial(left, right *coreauth.Auth) bool {
	if left == nil || right == nil || left.ID != right.ID ||
		!internalcodex.IsAgentIdentityMetadata(left.Metadata) ||
		!internalcodex.IsAgentIdentityMetadata(right.Metadata) {
		return false
	}
	leftRuntimeID := strings.TrimSpace(stringValue(left.Metadata, "agent_runtime_id"))
	rightRuntimeID := strings.TrimSpace(stringValue(right.Metadata, "agent_runtime_id"))
	leftPrivateKey := strings.TrimSpace(stringValue(left.Metadata, "agent_private_key"))
	rightPrivateKey := strings.TrimSpace(stringValue(right.Metadata, "agent_private_key"))
	return leftRuntimeID != "" && leftRuntimeID == rightRuntimeID &&
		leftPrivateKey != "" && leftPrivateKey == rightPrivateKey
}

func codexAgentIdentityTaskAdvanced(current, expected *coreauth.Auth) bool {
	if !sameCodexAgentIdentitySigningMaterial(current, expected) {
		return false
	}
	currentTaskID := strings.TrimSpace(stringValue(current.Metadata, "task_id"))
	expectedTaskID := strings.TrimSpace(stringValue(expected.Metadata, "task_id"))
	return currentTaskID != "" && currentTaskID != expectedTaskID
}

func (d credentialDiagnostics) persistCodexPlanTypeRefreshAuth(ctx context.Context, expected, refreshed *coreauth.Auth, planType string, accountID string, forcePersist bool) error {
	manager := d.manager
	if manager == nil || expected == nil || refreshed == nil {
		return fmt.Errorf("core auth manager unavailable")
	}
	ctx = d.writeContext(ctx)
	unlockDependency, errDependencyLock := d.resources.dependencies.lock(ctx)
	if errDependencyLock != nil {
		return errDependencyLock
	}
	lockedCtx, unlockAuth, errLock := manager.LockAuthMutation(ctx, expected)
	if errLock != nil {
		unlockDependency()
		return errLock
	}
	defer func() {
		unlockAuth()
		unlockDependency()
	}()
	current, ok := manager.GetByID(expected.ID)
	if !ok || current == nil || !d.bound() || !strings.EqualFold(strings.TrimSpace(current.Provider), "codex") || coreauth.ChatGPTWebAuthRetainedForDependents(current) {
		return errCodexPlanTypeRefreshCredentialChanged
	}
	if !canMergePlanRefresh(current, expected, forcePersist) {
		return errCodexPlanTypeRefreshCredentialChanged
	}
	auth := current.Clone()
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	if auth.Attributes == nil {
		auth.Attributes = make(map[string]string)
	}

	changed := forcePersist
	planType = strings.TrimSpace(planType)
	accountID = strings.TrimSpace(accountID)
	if planType != "" {
		currentPlanType := strings.TrimSpace(effectiveCodexPlanType(current))
		expectedPlanType := strings.TrimSpace(effectiveCodexPlanType(expected))
		if !strings.EqualFold(currentPlanType, expectedPlanType) && !strings.EqualFold(currentPlanType, planType) {
			return errCodexPlanTypeRefreshCredentialChanged
		}
	}
	accountMetadataKey := "account_id"
	if internalcodex.IsAgentIdentityMetadata(auth.Metadata) {
		accountMetadataKey = "chatgpt_account_id"
	}
	if accountID != "" {
		currentAccountID := strings.TrimSpace(internalcodex.EffectiveRequestAccountID(current.Metadata))
		expectedAccountID := strings.TrimSpace(internalcodex.EffectiveRequestAccountID(expected.Metadata))
		if currentAccountID != expectedAccountID && currentAccountID != accountID {
			return errCodexPlanTypeRefreshCredentialChanged
		}
	}
	if forcePersist {
		merged, conflict := mergeCodexPlanTypeRefreshMetadata(auth.Metadata, expected.Metadata, refreshed.Metadata)
		if conflict {
			return errCodexPlanTypeRefreshCredentialChanged
		}
		changed = merged || changed
	}
	if planType != "" {
		metadataChanged, conflict := setCodexPlanTypeRefreshMetadataString(auth.Metadata, current.Metadata, expected.Metadata, "plan_type", planType)
		if conflict {
			return errCodexPlanTypeRefreshCredentialChanged
		}
		attributeChanged, conflict := setCodexPlanTypeRefreshAttribute(auth.Attributes, current.Attributes, expected.Attributes, "plan_type", planType)
		if conflict {
			return errCodexPlanTypeRefreshCredentialChanged
		}
		changed = metadataChanged || attributeChanged || changed
	}
	if accountID != "" {
		metadataChanged, conflict := setCodexPlanTypeRefreshMetadataString(auth.Metadata, current.Metadata, expected.Metadata, accountMetadataKey, accountID)
		if conflict {
			return errCodexPlanTypeRefreshCredentialChanged
		}
		changed = metadataChanged || changed
	}

	if !changed {
		return nil
	}

	auth.UpdatedAt = time.Now().UTC()
	var (
		currentMatch bool
		errUpdate    error
	)
	if strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey]) != "" && manager.SupportsSourceConditionalSave() {
		_, currentMatch, errUpdate = manager.UpdateIfCurrentSourceHash(lockedCtx, current, auth)
	} else {
		_, currentMatch, errUpdate = manager.UpdateIfCurrent(lockedCtx, current, auth)
	}
	if errUpdate != nil {
		if outcome, explicit := coreauth.SaveOutcomeFromError(errUpdate); explicit && outcome == coreauth.SaveOutcomeRolledBack {
			return errCodexPlanTypeRefreshCredentialChanged
		}
		return errUpdate
	}
	if !currentMatch {
		return errCodexPlanTypeRefreshCredentialChanged
	}
	return nil
}

// A concurrent operator edit can advance the installation while a rotated
// grant is awaiting persistence. Only merge across it for a matching stable
// credential UID with the original grant and account evidence. A plan-only
// query always requires the selected revision.
func canMergePlanRefresh(current, expected *coreauth.Auth, rotated bool) bool {
	uid := coreauth.ChatGPTWebCredentialUID(expected)
	if uid != "" && coreauth.ChatGPTWebCredentialUID(current) != uid {
		return false
	}
	sameGrant := codexRefreshTokenFromMetadata(current.Metadata) == codexRefreshTokenFromMetadata(expected.Metadata) && codexAccessTokenFromMetadata(current.Metadata) == codexAccessTokenFromMetadata(expected.Metadata)
	if revision := expected.ManagementEditRevision(); revision != "" && current.ManagementEditRevision() == revision {
		return sameGrant
	}
	return rotated && uid != "" && sameGrant && codexRefreshTokenFromMetadata(expected.Metadata) != "" &&
		!current.Disabled && current.Status != coreauth.StatusDisabled &&
		internalcodex.EffectiveRequestAccountID(current.Metadata) == internalcodex.EffectiveRequestAccountID(expected.Metadata) &&
		stringValue(current.Metadata, "email") == stringValue(expected.Metadata, "email")
}

func setCodexPlanTypeRefreshMetadataString(target, current, before map[string]any, key, value string) (changed, conflict bool) {
	currentValue, currentExists := current[key]
	beforeValue, beforeExists := before[key]
	if currentExists != beforeExists || !reflect.DeepEqual(currentValue, beforeValue) {
		if strings.EqualFold(strings.TrimSpace(stringValue(current, key)), value) {
			return false, false
		}
		return false, true
	}
	if strings.EqualFold(strings.TrimSpace(stringValue(target, key)), value) {
		return false, false
	}
	target[key] = value
	return true, false
}

func setCodexPlanTypeRefreshAttribute(target, current, before map[string]string, key, value string) (changed, conflict bool) {
	currentValue, currentExists := current[key]
	beforeValue, beforeExists := before[key]
	if currentExists != beforeExists || currentValue != beforeValue {
		if strings.EqualFold(strings.TrimSpace(currentValue), value) {
			return false, false
		}
		return false, true
	}
	if strings.EqualFold(strings.TrimSpace(target[key]), value) {
		return false, false
	}
	target[key] = value
	return true, false
}

func mergeCodexPlanTypeRefreshMetadata(target, before, after map[string]any) (changed, conflict bool) {
	keys := make(map[string]struct{}, len(before)+len(after))
	for key := range before {
		keys[key] = struct{}{}
	}
	for key := range after {
		keys[key] = struct{}{}
	}
	for key := range keys {
		beforeValue, beforeExists := before[key]
		afterValue, afterExists := after[key]
		if beforeExists == afterExists && reflect.DeepEqual(beforeValue, afterValue) {
			continue
		}
		currentValue, currentExists := target[key]
		if currentExists == afterExists && reflect.DeepEqual(currentValue, afterValue) {
			continue
		}
		if currentExists != beforeExists || !reflect.DeepEqual(currentValue, beforeValue) {
			return changed, true
		}
		if afterExists {
			target[key] = afterValue
		} else {
			delete(target, key)
		}
		changed = true
	}
	return changed, false
}

func (d credentialDiagnostics) fetchCodexUsagePlanType(ctx context.Context, auth *coreauth.Auth, accessToken string, accountID string) (string, int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctxRequest, cancel := context.WithTimeout(ctx, defaultAPICallTimeout)
	defer cancel()

	if !d.current() {
		return "", 0, errCodexPlanTypeRefreshCredentialChanged
	}
	endpoint := d.resources.planUsageURL
	if endpoint == "" {
		endpoint = codexPlanTypeRefreshUsageURL
	}
	req, err := http.NewRequestWithContext(ctxRequest, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", 0, fmt.Errorf("build usage request: %w", err)
	}
	authorization, errAuthorization := internalcodex.AuthorizationHeader(auth.Metadata, accessToken, time.Now())
	if errAuthorization != nil {
		return "", 0, fmt.Errorf("build usage authorization: %w", errAuthorization)
	}
	req.Header.Set("Authorization", authorization)
	req.Header.Set("Content-Type", "application/json")
	softwareIdentity := d.codexPlanTypeRefreshSoftwareIdentity(auth)
	req.Header.Set("User-Agent", softwareIdentity.UserAgent)
	req.Header.Set("Originator", softwareIdentity.Originator)
	req.Header.Set("Version", softwareIdentity.Version)
	req.Header.Set("Chatgpt-Account-Id", strings.TrimSpace(accountID))
	if internalcodex.ChatGPTAccountIsFedRAMP(auth.Metadata) {
		req.Header.Set("X-OpenAI-Fedramp", "true")
	}

	httpClient := &http.Client{
		Timeout:   defaultAPICallTimeout,
		Transport: apiCallTransportFor(d.config, auth),
	}
	defer httpClient.CloseIdleConnections()
	resp, err := httpClient.Do(req)
	if err != nil {
		err = d.reportManagementProxyFailure(ctxRequest, auth, err)
		return "", 0, fmt.Errorf("usage request failed: %w", err)
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Errorf("codex usage response body close error: %v", errClose)
		}
	}()

	body, err := io.ReadAll(resp.Body)
	if !d.current() {
		return "", 0, errCodexPlanTypeRefreshCredentialChanged
	}
	if err != nil {
		err = d.reportManagementProxyFailure(ctxRequest, auth, err)
		return "", resp.StatusCode, fmt.Errorf("read usage response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if internalcodex.IsAgentIdentityMetadata(auth.Metadata) {
			body = internalcodex.SanitizeAgentIdentityErrorBody(auth.Metadata, body)
			return "", resp.StatusCode, codexUsageRequestError{statusCode: resp.StatusCode, body: body}
		}
		return "", resp.StatusCode, fmt.Errorf("usage request returned %d", resp.StatusCode)
	}

	var payload struct {
		PlanType  string `json:"plan_type"`
		PlanType2 string `json:"planType"`
	}
	if err = json.Unmarshal(body, &payload); err != nil {
		return "", resp.StatusCode, fmt.Errorf("decode usage response: %w", err)
	}

	planType := strings.TrimSpace(payload.PlanType)
	if planType == "" {
		planType = strings.TrimSpace(payload.PlanType2)
	}
	if planType == "" {
		return "", resp.StatusCode, fmt.Errorf("usage response missing plan_type")
	}
	return planType, resp.StatusCode, nil
}

func (d credentialDiagnostics) codexPlanTypeRefreshSoftwareIdentity(auth *coreauth.Auth) internalcodex.SoftwareIdentity {
	candidate := ""
	if auth != nil {
		for key, value := range auth.Attributes {
			if !strings.HasPrefix(key, "header:") || !strings.EqualFold(strings.TrimSpace(strings.TrimPrefix(key, "header:")), "User-Agent") {
				continue
			}
			candidate = value
			break
		}
	}
	if !internalcodex.ValidSoftwareIdentityUserAgent(candidate) {
		if snapshot := d.config; snapshot != nil {
			candidate = snapshot.CodexHeaderDefaults.UserAgent
		}
	}
	return internalcodex.ResolveSoftwareIdentity(candidate)
}

type codexUsageRequestError struct {
	statusCode int
	body       []byte
}

func (e codexUsageRequestError) Error() string {
	body := strings.TrimSpace(string(e.body))
	if len(body) > 512 {
		body = body[:512] + "..."
	}
	if body == "" {
		return fmt.Sprintf("usage request returned %d", e.statusCode)
	}
	return fmt.Sprintf("usage request returned %d: %s", e.statusCode, body)
}

func (e codexUsageRequestError) StatusCode() int { return e.statusCode }

func firstNonEmptyValue(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func codexAccessTokenFromMetadata(metadata map[string]any) string {
	if token := firstNonEmptyValue(stringValue(metadata, "access_token"), stringValue(metadata, "accessToken")); token != "" {
		return token
	}
	tokenRaw, ok := metadata["token"]
	if !ok || tokenRaw == nil {
		return ""
	}
	tokenMap, ok := tokenRaw.(map[string]any)
	if !ok {
		return ""
	}
	return firstNonEmptyValue(stringValue(tokenMap, "access_token"), stringValue(tokenMap, "accessToken"))
}

func codexRefreshTokenFromMetadata(metadata map[string]any) string {
	if token := firstNonEmptyValue(stringValue(metadata, "refresh_token"), stringValue(metadata, "refreshToken")); token != "" {
		return token
	}
	tokenRaw, ok := metadata["token"]
	if !ok || tokenRaw == nil {
		return ""
	}
	tokenMap, ok := tokenRaw.(map[string]any)
	if !ok {
		return ""
	}
	return firstNonEmptyValue(stringValue(tokenMap, "refresh_token"), stringValue(tokenMap, "refreshToken"))
}
