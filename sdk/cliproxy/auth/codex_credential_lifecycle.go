package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/tidwall/gjson"
)

var errCodexRefreshPersistence = errors.New("refreshed credential could not be persisted")

// CodexRefreshFailure contains only local messages and allowlisted diagnostics.
// In particular, never proxy the token endpoint's body or an error's URL.
type CodexRefreshFailure struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	HTTPStatus int    `json:"http_status"`
	Stage      string `json:"stage"`
}

// CodexCredentialLifecycle describes evidence for one installed grant. It is
// deliberately not reconstructed from last_refresh or user-provided metadata.
type CodexCredentialLifecycle struct {
	AccessTokenExpiresAt time.Time
	NextRefreshAfter     time.Time
	RequiresSignIn       bool
	RenewalState         string
	RecoveryStage        string
	Adopted              bool
	InferenceVerified    bool
	RenewalVerified      bool
	RenewalVerifiedAt    time.Time
	RefreshError         *CodexRefreshFailure
	NextAction           string
}

// Immutable once published. Auth clones may share this record.
type codexRenewalEvidence struct {
	verifiedAt time.Time
	blocked    bool
	failure    CodexRefreshFailure
}

// IsCodexOAuthCredential excludes API keys even when they also contain an email.
func IsCodexOAuthCredential(a *Auth) bool {
	return isCodexRefreshSource(a) && !codex.IsAgentIdentityMetadata(a.Metadata)
}

// Agent Identity can retain an OAuth grant for an explicit mode conversion.
// It never opts into ordinary OAuth scheduling or targeted reauthorization.
func isCodexRefreshSource(a *Auth) bool {
	if a == nil || !strings.EqualFold(strings.TrimSpace(a.Provider), "codex") ||
		a.Attributes["config_id"] != "" || a.Attributes["compat_name"] != "" ||
		authAccessToken(a) == "" && a.CodexRefreshGrant() == "" {
		return false
	}
	for _, key := range []string{"api_key", "apiKey", "api-key", "OPENAI_API_KEY"} {
		if strings.TrimSpace(a.Attributes[key]) != "" || authMetadataString(a, key) != "" {
			return false
		}
	}
	for _, key := range []string{"auth_kind", "auth_mode", "authMode"} {
		for _, value := range []string{a.Attributes[key], authMetadataString(a, key)} {
			if value = strings.TrimSpace(value); value != "" && !strings.EqualFold(value, "oauth") &&
				!(key != "auth_kind" && strings.EqualFold(value, "agentIdentity") && codex.IsAgentIdentityMetadata(a.Metadata)) {
				return false
			}
		}
	}
	return true
}

// CodexRecoverySource binds a management operation to an unambiguous runtime
// installation and storage revision. The caller must recheck under LockAuthMutation.
func (m *Manager) CodexRecoverySource(expected *Auth) (Store, uint64, bool) {
	if m == nil || !IsCodexOAuthCredential(expected) || authIsRuntimeOnly(expected) ||
		authSourceHash(expected) == "" || expected.Index == "" || expected.installationID == "" {
		return nil, 0, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	current := m.credentials.get(expected.ID)
	if !requestPreparationMatchesCurrent(current, expected) || current.Index != expected.Index ||
		len(m.credentials.owners(expected.Index)) != 1 || current.RuntimeInstanceRetired() {
		return nil, 0, false
	}
	return m.store, m.storeRevision, true
}

// CodexLoginStoreVersion pins ordinary login creation to the original store.
// An in-memory manager can still be paired with a handler-owned token store.
func (m *Manager) CodexLoginStoreVersion() (revision uint64, persistent bool) {
	if m == nil {
		return 0, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.storeRevision, m.store != nil
}

type codexStoreRevisionKey struct{}

type codexRefreshBinding struct {
	revision uint64
	instance *authInstanceState
}

// Pin both the journal and the eventual commit to the same manager store.
// The caller holds m.mu. Journal resolution and I/O happen after unlocking.
func (m *Manager) codexRefreshContextLocked(ctx context.Context, a *Auth) context.Context {
	if a == nil || !strings.EqualFold(a.Provider, "codex") {
		return ctx
	}
	return context.WithValue(codex.WithRefreshStore(ctx, m.store), codexStoreRevisionKey{}, codexRefreshBinding{
		revision: m.storeRevision, instance: a.instanceState,
	})
}

func (m *Manager) codexRefreshCurrentLocked(ctx context.Context, current, baseline *Auth) bool {
	if baseline == nil || !strings.EqualFold(baseline.Provider, "codex") {
		return true
	}
	binding, pinned := ctx.Value(codexStoreRevisionKey{}).(codexRefreshBinding)
	return !pinned || binding.revision == m.storeRevision && current != nil &&
		binding.instance != nil && binding.instance == current.instanceState &&
		current.CodexRefreshGrant() == baseline.CodexRefreshGrant() && authAccessToken(current) == authAccessToken(baseline) &&
		sameCodexIdentityFields(current, baseline)
}

func (a *Auth) codexRefreshBlocked() bool {
	return a != nil && a.codexRenewal != nil && a.codexRenewal.blocked
}

// A marker avoids calling executor code while the manager lock is held.
// SDK executors may use a separate source without a local OAuth grant.
type codexLocalRefresh interface {
	RequiresCodexRefreshGrant()
}

func (a *Auth) codexGrantMissing(executor ProviderExecutor) bool {
	if a == nil || !strings.EqualFold(strings.TrimSpace(a.Provider), "codex") || a.CodexRefreshGrant() != "" {
		return false
	}
	if executor == nil {
		// Standalone diagnostics can identify access-only credentials, but
		// a provider name by itself says nothing about refresh capability.
		return authAccessToken(a) != ""
	}
	_, required := executor.(codexLocalRefresh)
	return required
}

// CodexRefreshGrant accepts both import aliases and SDK login storage.
func (a *Auth) CodexRefreshGrant() string {
	if token := authMetadataString(a, "refresh_token"); token != "" {
		return token
	}
	if token := authMetadataString(a, "refreshToken"); token != "" {
		return token
	}
	if storage := codexStorageFallback(a, "refresh_token", "refreshToken"); storage != nil {
		return strings.TrimSpace(storage.RefreshToken)
	}
	return ""
}

// An explicitly cleared field must not revive an older SDK storage value.
func codexStorageFallback(a *Auth, key, alias string) *codex.CodexTokenStorage {
	if a == nil || a.Storage == nil || !strings.EqualFold(a.Provider, "codex") {
		return nil
	}
	_, canonical := a.Metadata[key]
	_, legacy := a.Metadata[alias]
	if canonical || legacy || codex.IsAgentIdentityMetadata(a.Metadata) {
		return nil
	}
	storage, _ := a.Storage.(*codex.CodexTokenStorage)
	return storage
}

// carryCodexEvidence prevents stale clones, watcher reloads and operator edits
// from manufacturing successes or erasing a rejected grant on an access-only edit.
func carryCodexEvidence(previous, next *Auth) {
	if previous == next || next == nil || !strings.EqualFold(next.Provider, "codex") {
		return
	}
	next.codexRenewal = nil
	next.InferenceVerifiedAt = time.Time{}
	if !isCodexRefreshSource(previous) || !isCodexRefreshSource(next) {
		return
	}
	sameGrant := previous.CodexRefreshGrant() == next.CodexRefreshGrant()
	if sameGrant && previous.codexRefreshBlocked() {
		next.codexRenewal = previous.codexRenewal
		next.NextRefreshAfter = time.Time{}
	}
	// A spent grant remains blocked across replacements. Positive runtime
	// evidence belongs only to this exact, still-live credential instance.
	if previous.instanceState == nil || previous.instanceState != next.instanceState ||
		previous.instanceID != next.instanceID || previous.RuntimeInstanceRetired() ||
		!sameGrant || authAccessToken(previous) != authAccessToken(next) ||
		!sameCodexIdentityFields(previous, next) || !sameCodexEvidenceStorage(previous, next) {
		if !sameGrant && next.NextRefreshAfter.Equal(previous.NextRefreshAfter) {
			next.NextRefreshAfter = time.Time{}
		}
		return
	}
	next.codexRenewal = previous.codexRenewal
	if next.codexRenewal != nil && next.codexRenewal.failure.Code != "" && !next.codexRenewal.blocked && next.NextRefreshAfter.IsZero() {
		next.NextRefreshAfter = previous.NextRefreshAfter
	}
	next.InferenceVerifiedAt = previous.InferenceVerifiedAt
}

// An SDK credential may keep its owner exclusively in token storage. Compare
// only identity fields that are not already supplied by the metadata map.
func sameCodexEvidenceStorage(previous, next *Auth) bool {
	left, _ := previous.Storage.(*codex.CodexTokenStorage)
	right, _ := next.Storage.(*codex.CodexTokenStorage)
	if left == right {
		return true
	}
	var empty codex.CodexTokenStorage
	if left == nil {
		left = &empty
	}
	if right == nil {
		right = &empty
	}
	if left.AccountID != right.AccountID && authMetadataString(previous, "account_id") == "" && authMetadataString(previous, "accountId") == "" {
		return false
	}
	if left.IDToken != right.IDToken && authMetadataString(previous, "id_token") == "" && authMetadataString(previous, "idToken") == "" {
		return false
	}
	return left.Email == right.Email || authMetadataString(previous, "email") != ""
}

func sameCodexIdentityFields(previous, next *Auth) bool {
	// Runtime metadata mutations can keep the installation ID and both
	// tokens unchanged. A different owner must not inherit a stale outcome.
	for _, key := range []string{
		"account_id", "accountId", "chatgpt_account_id", "user_id", "chatgpt_user_id",
		"sub", "id_token", "idToken", "email", "credential_uid", "auth_mode", "authMode",
	} {
		if authMetadataString(previous, key) != authMetadataString(next, key) {
			return false
		}
	}
	return true
}

// Only a successful executor refresh that installs a different, usable access
// token is evidence of renewal. Metadata changes and OAuth exchanges do not count.
func confirmCodexRenewal(ctx context.Context, before, installed *Auth) {
	// Public UpdateRefreshedIfCurrent callers cannot attest a refresh just by
	// supplying a new token or a timestamp. Only manager refresh paths pin it.
	binding, pinned := ctx.Value(codexStoreRevisionKey{}).(codexRefreshBinding)
	if !pinned || !isCodexRefreshSource(before) || !isCodexRefreshSource(installed) ||
		binding.instance == nil || binding.instance != before.instanceState ||
		before.ID != installed.ID || installed.installationID == "" || installed.RuntimeInstanceRetired() ||
		before.CodexRefreshGrant() == "" || authAccessToken(installed) == "" ||
		authAccessToken(installed) == authAccessToken(before) {
		return
	}
	now := time.Now().UTC()
	if expiry, ok := installed.AccessTokenExpirationTime(); !ok || !expiry.After(now) {
		return
	}
	installed.codexRenewal = &codexRenewalEvidence{verifiedAt: now}
}

func codexRefreshFailure(err error) *codexRenewalEvidence {
	f := CodexRefreshFailure{Code: "refresh_failed", Message: "Credential renewal failed.", Stage: codex.RefreshFailureStage(err)}
	if errors.Is(err, errCodexNoNewAccess) {
		f.Code, f.Stage, f.Message = "refresh_no_new_access", "refresh", "Renewal did not provide a new usable access token."
		return &codexRenewalEvidence{failure: f}
	}
	if errors.Is(err, errCodexRefreshPersistence) {
		f.Code, f.Stage, f.Message = "refresh_persist_failed", "save", "Refreshed credential could not be saved."
		return &codexRenewalEvidence{failure: f}
	}
	if f.Stage == "" {
		f.Stage = "refresh"
	}
	if status := statusCodeFromError(err); status >= 400 && status <= 599 {
		f.HTTPStatus = status
	}
	if codex.RefreshOutcomeUnknown(err) {
		f.Code = codex.RefreshOutcomeUnknownCode
		f.Message = "Renewal outcome is unknown. Recover the latest credentials or sign in again."
		return &codexRenewalEvidence{blocked: true, failure: f}
	}
	if codex.IsRefreshPreSendError(err) {
		f.Code, f.Message = "refresh_pre_send", "Could not connect to the token endpoint."
		return &codexRenewalEvidence{failure: f}
	}
	var rejected *codex.RefreshRejectedError
	var local *Error
	var code string
	switch {
	case errors.As(err, &rejected):
		code = rejected.ExecutionResultErrorCode()
		f.HTTPStatus = rejected.RejectionStatus()
	case errors.As(err, &local):
		code = strings.ToLower(strings.TrimSpace(local.Code))
	}
	if code == "" || code == "refresh_failed" {
		code = legacyCodexRejection(err.Error(), &f)
	}
	if codexTerminalRejection(code) {
		f.Code, f.Message = code, "The refresh grant was rejected. Sign in again."
		if code == "invalid_client" {
			f.Message = "The OAuth client was rejected. Check the client configuration before signing in again."
		}
		return &codexRenewalEvidence{blocked: true, failure: f}
	}
	return &codexRenewalEvidence{failure: f}
}

// Older executors returned an exact error code or a prefixed OAuth response.
// Never infer grant consumption from free-form descriptions or proxy errors.
func legacyCodexRejection(raw string, failure *CodexRefreshFailure) string {
	if len(raw) > 64<<10 || failure.HTTPStatus != 0 && failure.HTTPStatus != 400 && failure.HTTPStatus != 401 && failure.HTTPStatus != 403 {
		return ""
	}
	raw = strings.TrimSpace(raw)
	prefix, body, split := strings.Cut(raw, ":")
	if code := strings.ToLower(strings.TrimSpace(prefix)); codexTerminalRejection(code) {
		return code
	}
	if split && strings.HasPrefix(prefix, "token refresh failed with status ") {
		switch strings.TrimPrefix(prefix, "token refresh failed with status ") {
		case "400":
			failure.HTTPStatus = http.StatusBadRequest
		case "401":
			failure.HTTPStatus = http.StatusUnauthorized
		case "403":
			failure.HTTPStatus = http.StatusForbidden
		default:
			return ""
		}
		raw = strings.TrimSpace(body)
	}
	if !gjson.Valid(raw) {
		return ""
	}
	for _, key := range []string{"error.code", "error", "code"} {
		if field := gjson.Get(raw, key); field.Type == gjson.String && codexTerminalRejection(field.Str) {
			return field.Str
		}
	}
	return ""
}

func codexTerminalRejection(code string) bool {
	switch code {
	case "invalid_grant", "invalid_client", "refresh_token_reused", "refresh_token_expired", "refresh_token_invalidated", "refresh_token_revoked", "token_revoked":
		return true
	}
	return false
}

// recordCodexRefreshFailure is shared by automatic, linked and manual refresh.
// Never disable a still-usable access token or replace a concurrent cooldown.
func (m *Manager) recordCodexRefreshFailure(ctx context.Context, expected *Auth, err error) bool {
	if err == nil || !isCodexRefreshSource(expected) {
		return false
	}
	evidence := codexRefreshFailure(err)
	if errors.Is(err, context.Canceled) && !evidence.blocked {
		return false
	}
	now := time.Now()
	m.mu.Lock()
	current := m.credentials.get(expected.ID)
	if !runtimeMetadataMutationMatchesCurrent(current, expected) || !m.codexRefreshCurrentLocked(ctx, current, expected) ||
		!sameCodexEvidenceStorage(current, expected) {
		m.mu.Unlock()
		return false
	}
	current.NextRefreshAfter = time.Time{}
	if !evidence.blocked {
		// A retry changes the latest attempt, not the last confirmed installation.
		// Copy from the live grant only; previously issued snapshots are immutable.
		if prior := current.codexRenewal; prior != nil && !prior.blocked {
			evidence.verifiedAt = prior.verifiedAt
		}
		current.NextRefreshAfter = now.Add(refreshFailureBackoff)
		if expiry, ok := current.AccessTokenExpirationTime(); ok && expiry.After(now) && expiry.Before(current.NextRefreshAfter) {
			current.NextRefreshAfter = expiry
		}
	}
	current.codexRenewal = evidence
	m.credentials.updateManagementAuthCatalogLocked(current)
	m.mu.Unlock()
	m.queueRefreshReschedule(expected.ID)
	return true
}

func (a *Auth) codexQuotaBlocked(now time.Time) bool {
	blocked := func(q QuotaState, unavailable bool, retry time.Time, failure *Error) bool {
		return q.Exceeded && q.NextRecoverAt.After(now) ||
			unavailable && retry.After(now) && (q.Exceeded || failure != nil && failure.HTTPStatus == http.StatusTooManyRequests)
	}
	if blocked(a.Quota, a.Unavailable, a.NextRetryAfter, a.LastError) || a.Disabled && CodexQuotaAutoDisableReason(a) != "" {
		return true
	}
	for _, state := range a.ModelStates {
		if state != nil && blocked(state.Quota, state.Unavailable, state.NextRetryAfter, state.LastError) {
			return true
		}
	}
	return false
}

// CodexLifecycleAt reports runtime evidence separately from scheduling and quota.
func (a *Auth) CodexLifecycleAt(now time.Time) CodexCredentialLifecycle {
	var result CodexCredentialLifecycle
	if !IsCodexOAuthCredential(a) {
		return result
	}
	result.Adopted = a.installationID != "" && !a.RuntimeInstanceRetired()
	result.AccessTokenExpiresAt, _ = a.AccessTokenExpirationTime()
	result.RenewalState = "awaiting_first_renewal"
	retryPending := false
	if result.Adopted && !a.Disabled && a.Status != StatusDisabled && a.CodexRefreshGrant() != "" && a.LifecycleRefreshable() {
		// Dynamic evaluators depend on the running loop's cadence. Do not
		// invent a sliding deadline or invoke ShouldRefresh from a list read.
		if a.NextRefreshAfter.After(now) {
			retryPending = true
			result.NextRefreshAfter = a.NextRefreshAfter
		} else if _, dynamic := a.Runtime.(RefreshEvaluator); !dynamic {
			expiry := result.AccessTokenExpiresAt
			if authAccessToken(a) == "" {
				// A grant-only record can still carry a scheduler deadline.
				expiry, _ = expirationFromMap(a.Metadata)
			}
			if next, scheduled := nextRefreshForExpiration(now, a, expiry); scheduled && next.After(now) {
				result.NextRefreshAfter = next
			}
		}
	}
	if result.Adopted {
		result.InferenceVerified = !a.InferenceVerifiedAt.IsZero()
		if evidence := a.codexRenewal; evidence != nil {
			result.RenewalVerifiedAt = evidence.verifiedAt
			result.RenewalVerified = !evidence.verifiedAt.IsZero()
			if failure := evidence.failure; failure.Code != "" {
				result.RefreshError = &failure
			}
		}
	}
	expired := authAccessToken(a) == "" || !result.AccessTokenExpiresAt.IsZero() && !result.AccessTokenExpiresAt.After(now)
	result.RequiresSignIn = a.codexRefreshBlocked() || a.LifecycleState() == LifecycleStateReauthRequired ||
		expired && !authHasRefreshCredential(a)
	switch {
	case result.RefreshError != nil && result.RefreshError.Code == codex.RefreshOutcomeUnknownCode:
		result.RenewalState, result.RecoveryStage = codex.RefreshOutcomeUnknownCode, codex.RefreshOutcomeUnknownCode
		result.NextAction = "sign_in"
	case result.RequiresSignIn:
		result.RenewalState, result.RecoveryStage, result.NextAction = "sign_in_required", "sign_in_required", "sign_in"
		if expired {
			result.RenewalState = "expired_sign_in_required"
		}
	default:
		// A normal future refresh check is not a continuation of a past backoff.
		if result.RefreshError != nil && retryPending {
			result.RenewalState = "retry_scheduled"
		} else if result.RenewalVerified {
			result.RenewalState = "renewal_verified"
		}
		switch {
		case a.codexQuotaBlocked(now):
			result.RecoveryStage = "quota_blocked"
		case result.RenewalVerified:
			result.RecoveryStage = "renewal_verified"
		case result.InferenceVerified:
			result.RecoveryStage = "inference_verified"
		case result.Adopted:
			result.RecoveryStage = "loaded"
		}
	}
	return result
}
