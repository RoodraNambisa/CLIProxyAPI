package management

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

func (h *Handler) buildAuthFileEntry(auth *coreauth.Auth) gin.H {
	return h.buildAuthFileEntryAt(auth, time.Now())
}

func (h *Handler) buildAuthFileEntryAt(auth *coreauth.Auth, now time.Time) gin.H {
	if auth == nil {
		return nil
	}
	return h.buildAuthFileEntryAtWithRuntime(auth, now, h.authFileRuntimeSummary(auth.ID))
}

func (h *Handler) buildAuthFileEntryAtWithRuntime(auth *coreauth.Auth, now time.Time, runtimeSummary authFileRuntimeSummary) gin.H {
	if auth == nil {
		return nil
	}
	auth.EnsureIndex()
	configBacked := auth.Attributes["config_id"] != ""
	runtimeOnly := isRuntimeOnlyAuth(auth) && !configBacked
	if runtimeOnly && (auth.Disabled || auth.Status == coreauth.StatusDisabled) {
		return nil
	}
	path := strings.TrimSpace(authAttribute(auth, "path"))
	if path == "" && !runtimeOnly && !configBacked {
		return nil
	}
	name := strings.TrimSpace(auth.FileName)
	managedName, managedPath := h.credentialFiles().managedAuthFileName(path)
	if managedPath {
		name = managedName
	}
	if name == "" {
		name = auth.ID
	}
	entry := gin.H{
		"id":             auth.ID,
		"auth_index":     auth.Index,
		"routing_alias":  coreauth.CredentialRoutingAlias(auth),
		"name":           name,
		"type":           strings.TrimSpace(auth.Provider),
		"provider":       strings.TrimSpace(auth.Provider),
		"label":          auth.Label,
		"status":         auth.Status,
		"status_message": auth.StatusMessage,
		"disabled":       auth.Disabled,
		"unavailable":    auth.Unavailable,
		"runtime_only":   runtimeOnly,
		"source":         "memory",
		"size":           int64(0),
	}
	if revision := auth.ManagementEditRevision(); revision != "" && !runtimeOnly {
		entry["credential_revision"] = revision
	}
	applyProviderCredentialSummary(entry, auth)
	if auth.Provider == "meta" {
		for _, k := range []string{"subs_tier_name", "subs_tier_id", "is_subs_active", "dca_expired"} {
			if v, ok := auth.Metadata[k]; ok {
				entry[k] = v
			}
		}
	}
	if auth.Provider == "devin" {
		for _, k := range []string{"user_name", "plan", "quota_signals"} {
			if v, ok := auth.Metadata[k]; ok {
				entry[k] = v
			}
		}
	}
	applyAuthCooldownStatus(entry, summarizeAuthCooldown(auth, now))
	entry["proxy_route"] = h.authFileProxyRoute(auth, runtimeSummary)
	if auth.ExecutionProvider() == "codex" {
		entry["codex_state"] = gin.H{"enabled": h.currentConfig() != nil && h.currentConfig().Codex.StateOverride.Enabled, "models": auth.CodexState().Managed.Snapshots(auth.ID, now), "cookie": auth.CodexState().Managed.CookieSnapshot(auth.ID, now), "cookies": auth.CodexState().Managed.CookieSnapshots(auth.ID, now)}
	}
	if manager := h.coreAuthRuntimeManager(); manager != nil {
		entry["request_limit"] = manager.AuthRequestLimitSummary(auth)
		if order := manager.FillOrderSummary(auth); order != nil {
			entry["fill_order"] = order
			entry["fill_order_revision"] = manager.FillOrderRevision()
		}
		entry["response_model_rewrite"] = manager.AuthResponseModelRewriteSummary(auth, false)
		entry["error_history"] = manager.AuthErrorHistory(auth.ID, false)
	}
	if email := authEmail(auth); email != "" {
		entry["email"] = email
	}
	if planType := effectiveCodexPlanType(auth); planType != "" {
		entry["plan_type"] = planType
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		h.applyCodexUpstreamInfo(entry, auth)
		cfg := h.currentConfig()
		enabled := cfg != nil && cfg.Codex.ObserveQuota
		entry["quota_observation_enabled"] = enabled
		if version := auth.CodexQuotaVersion(enabled); version != "" {
			entry["quota_observation_version"] = version
		}
		if observation := auth.CodexQuotaSnapshot(); observation != nil {
			entry["quota_observation"] = observation
		}
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") && !codexAuthUsesAPIKeyCredential(auth) {
		applyCodexAuthModeSummary(entry, auth.Metadata, now)
		entry[codex.FingerprintModeMetadataKey] = codex.EffectiveFingerprintMode(auth.Metadata)
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "xai") {
		entry["using_api"] = effectiveXAIUsingAPI(auth)
		h.applyXAIUpstreamInfo(entry, auth)
		entry["websockets"] = authBooleanValue(auth, "websockets")
	}
	if runtimeSummary.proxyBinding != nil {
		entry["proxy_binding"] = *runtimeSummary.proxyBinding
	}
	if accountType, account := auth.AccountInfo(); !configBacked && (accountType != "" || account != "") {
		if accountType != "" {
			entry["account_type"] = accountType
		}
		if account != "" && accountType != "api_key" {
			entry["account"] = account
		}
	}
	if !auth.CreatedAt.IsZero() {
		entry["created_at"] = auth.CreatedAt
	}
	if !auth.UpdatedAt.IsZero() {
		entry["modtime"] = auth.UpdatedAt
		entry["updated_at"] = auth.UpdatedAt
	}
	if !auth.InferenceVerifiedAt.IsZero() {
		entry["inference_verified_at"] = auth.InferenceVerifiedAt
	}
	if !auth.LastRefreshedAt.IsZero() {
		entry["last_refresh"] = auth.LastRefreshedAt
	}
	if auth.LastError != nil {
		entry["last_error"] = auth.LastError
		if auth.LastError.HTTPStatus > 0 {
			entry["last_error_status_code"] = auth.LastError.HTTPStatus
		}
	}
	detailLevel := config.ManagementDiagnosticsDetailSafe
	if cfg := h.currentConfig(); cfg != nil {
		detailLevel = cfg.RemoteManagement.Diagnostics.ResolvedDetailLevel()
	}
	applyChatGPTWebAuthFileSummaryWithDetail(entry, auth, now, detailLevel, runtimeSummary)
	if !auth.NextRetryAfter.IsZero() {
		entry["next_retry_after"] = auth.NextRetryAfter
	}
	regularFile := false
	if path != "" {
		entry["path"] = path
		entry["source"] = "file"
		if info, err := os.Stat(path); err == nil {
			regularFile = info.Mode().IsRegular()
			entry["size"] = info.Size()
			entry["modtime"] = info.ModTime()
		} else if os.IsNotExist(err) {
			// Hide credentials removed from disk but still lingering in memory.
			if !runtimeOnly && (auth.Disabled || auth.Status == coreauth.StatusDisabled || strings.EqualFold(strings.TrimSpace(auth.StatusMessage), "removed via management api")) {
				return nil
			}
			entry["source"] = "memory"
		} else {
			log.WithError(err).Warnf("failed to stat auth file %s", path)
		}
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		applyCodexCredentialLifecycle(entry, auth, now, managedPath && regularFile, h.coreAuthRuntimeManager())
	}
	if claims := extractCodexIDTokenClaims(auth); claims != nil {
		entry["id_token"] = claims
	}
	if weight, present := configuredAuthFileWeight(auth); present {
		entry["weight"] = weight
	}
	// Expose priority from Attributes (set by synthesizer from JSON "priority" field).
	// Fall back to Metadata for auths registered via UploadAuthFile (no synthesizer).
	if p := strings.TrimSpace(authAttribute(auth, "priority")); p != "" {
		if parsed, err := strconv.Atoi(p); err == nil {
			entry["priority"] = parsed
		}
	} else if auth.Metadata != nil {
		if rawPriority, ok := auth.Metadata["priority"]; ok {
			switch v := rawPriority.(type) {
			case float64:
				entry["priority"] = int(v)
			case int:
				entry["priority"] = v
			case string:
				if parsed, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
					entry["priority"] = parsed
				}
			}
		}
	}
	// Expose note from Attributes (set by synthesizer from JSON "note" field).
	// Fall back to Metadata for auths registered via UploadAuthFile (no synthesizer).
	if note := strings.TrimSpace(authAttribute(auth, "note")); note != "" {
		entry["note"] = note
	} else if auth.Metadata != nil {
		if rawNote, ok := auth.Metadata["note"].(string); ok {
			if trimmed := strings.TrimSpace(rawNote); trimmed != "" {
				entry["note"] = trimmed
			}
		}
	}
	return entry
}

func extractCodexIDTokenClaims(auth *coreauth.Auth) gin.H {
	if auth == nil || auth.Metadata == nil {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return nil
	}
	claims := codex.IDTokenClaimsFromMetadata(auth.Metadata)
	if claims == nil {
		return nil
	}

	result := gin.H{}
	if v := strings.TrimSpace(claims.CodexAuthInfo.ChatgptAccountID); v != "" {
		result["chatgpt_account_id"] = v
	}
	if v := strings.TrimSpace(claims.CodexAuthInfo.ChatgptPlanType); v != "" {
		result["plan_type"] = v
	}
	if v := claims.CodexAuthInfo.ChatgptSubscriptionActiveStart; v != nil {
		result["chatgpt_subscription_active_start"] = v
	}
	if v := claims.CodexAuthInfo.ChatgptSubscriptionActiveUntil; v != nil {
		result["chatgpt_subscription_active_until"] = v
	}

	if len(result) == 0 {
		return nil
	}
	return result
}

func effectiveCodexPlanType(auth *coreauth.Auth) string {
	if auth == nil {
		return ""
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return ""
	}
	if auth.Attributes != nil {
		if planType := strings.TrimSpace(auth.Attributes["plan_type"]); planType != "" {
			return planType
		}
	}
	return codex.EffectivePlanType(auth.Metadata)
}

func applyCodexAuthModeSummary(entry gin.H, metadata map[string]any, now time.Time) {
	if entry == nil {
		return
	}
	mode := codex.EffectiveAuthMode(metadata)
	entry["auth_mode"] = mode
	entry["auth_mode_label"] = codex.AuthModeLabel(metadata)
	entry["can_convert_to_agent_identity"] = false
	entry["can_convert_to_oauth"] = false
	if mode == codex.AgentIdentityAuthMode {
		entry["can_convert_to_oauth"] = codex.OAuthModeAvailable(metadata, now)
		return
	}
	entry["can_convert_to_agent_identity"] = codex.HasStoredAgentIdentity(metadata) || codex.OAuthModeAvailable(metadata, now)
}

func codexAuthUsesAPIKeyCredential(auth *coreauth.Auth) bool {
	if auth == nil {
		return false
	}
	for _, key := range []string{"api_key", "apiKey", "api-key", "OPENAI_API_KEY"} {
		if strings.TrimSpace(authAttribute(auth, key)) != "" || stringValue(auth.Metadata, key) != "" {
			return true
		}
	}
	authKind := strings.TrimSpace(authAttribute(auth, "auth_kind"))
	if authKind == "" {
		authKind = strings.TrimSpace(stringValue(auth.Metadata, "auth_kind"))
	}
	return strings.EqualFold(authKind, "apikey") || strings.EqualFold(authKind, "api_key") || strings.EqualFold(authKind, "api-key")
}

func authEmail(auth *coreauth.Auth) string {
	if auth == nil {
		return ""
	}
	if auth.Metadata != nil {
		if v, ok := auth.Metadata["email"].(string); ok {
			return strings.TrimSpace(v)
		}
	}
	if auth.Attributes != nil {
		if v := strings.TrimSpace(auth.Attributes["email"]); v != "" {
			return v
		}
		if v := strings.TrimSpace(auth.Attributes["account_email"]); v != "" {
			return v
		}
	}
	return ""
}

func authAttribute(auth *coreauth.Auth, key string) string {
	if auth == nil || len(auth.Attributes) == 0 {
		return ""
	}
	return auth.Attributes[key]
}

func authBooleanValue(auth *coreauth.Auth, key string) bool {
	value, _ := authOptionalBooleanValue(auth, key)
	return value
}

func authOptionalBooleanValue(auth *coreauth.Auth, key string) (bool, bool) {
	if auth == nil {
		return false, false
	}
	if auth.Attributes != nil {
		if raw := strings.TrimSpace(auth.Attributes[key]); raw != "" {
			if parsed, errParse := strconv.ParseBool(raw); errParse == nil {
				return parsed, true
			}
		}
	}
	if auth.Metadata == nil {
		return false, false
	}
	switch value := auth.Metadata[key].(type) {
	case bool:
		return value, true
	case string:
		parsed, errParse := strconv.ParseBool(strings.TrimSpace(value))
		if errParse == nil {
			return parsed, true
		}
	default:
	}
	return false, false
}

func effectiveXAIUsingAPI(auth *coreauth.Auth) bool {
	if auth == nil {
		return true
	}
	if value, ok := authOptionalBooleanValue(auth, "using_api"); ok {
		return value
	}
	authKind := strings.TrimSpace(authAttribute(auth, "auth_kind"))
	if authKind == "" && auth.Metadata != nil {
		if value, ok := auth.Metadata["auth_kind"].(string); ok {
			authKind = strings.TrimSpace(value)
		}
	}
	return !strings.EqualFold(authKind, "oauth")
}

func jsonBoolField(data []byte, key string) bool {
	value, _ := jsonOptionalBoolField(data, key)
	return value
}

func jsonOptionalBoolField(data []byte, key string) (bool, bool) {
	value := gjson.GetBytes(data, key)
	switch value.Type {
	case gjson.True:
		return true, true
	case gjson.False:
		return false, true
	case gjson.String:
		parsed, errParse := strconv.ParseBool(strings.TrimSpace(value.String()))
		if errParse == nil {
			return parsed, true
		}
	default:
	}
	return false, false
}

func effectiveXAIUsingAPIFromJSON(data []byte) bool {
	if value, ok := jsonOptionalBoolField(data, "using_api"); ok {
		return value
	}
	authKind := strings.TrimSpace(gjson.GetBytes(data, "auth_kind").String())
	return !strings.EqualFold(authKind, "oauth")
}

func isRuntimeOnlyAuth(auth *coreauth.Auth) bool {
	if auth == nil || len(auth.Attributes) == 0 {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(auth.Attributes["runtime_only"]), "true")
}

// Use the already loaded snapshot for list reads. The start and save paths
// independently validate the actual file generation under the managed root.
func applyCodexCredentialLifecycle(entry gin.H, auth *coreauth.Auth, now time.Time, managed bool, manager *coreauth.Manager) {
	entry["codex_reauthorize_supported"] = false
	// Legacy runtime errors can contain complete responses or credential URLs.
	// Keep their public status and use only scrubbed text in the file list.
	safe := func(raw string) string {
		clean, _ := managementdiag.ProcessResponseBody(probeSafeText(raw, auth, nil, 4096), managementdiag.DetailLevelSafe, 4096)
		return clean
	}
	if auth.StatusMessage != "" {
		entry["status_message"] = safe(auth.StatusMessage)
	}
	if last := auth.LastError; last != nil {
		entry["last_error"] = &coreauth.Error{Code: safe(last.Code), Message: safe(last.Message), HTTPStatus: last.HTTPStatus, Retryable: last.Retryable}
	}
	if !coreauth.IsCodexOAuthCredential(auth) {
		return
	}
	status := auth.CodexLifecycleAt(now)
	if managed && status.Adopted {
		if _, local := codexRecoverySource(manager, auth); local {
			_, entry["codex_reauthorize_supported"] = codex.RecoveryIdentityFromMetadata(auth.Metadata)
		}
	}
	entry["adopted"] = status.Adopted
	entry["requires_sign_in"] = status.RequiresSignIn
	entry["inference_verified"] = status.InferenceVerified
	entry["renewal_verified"] = status.RenewalVerified
	if t, valid := jsonSafeTimestamp(status.RenewalVerifiedAt); status.RenewalVerified && valid && !t.IsZero() {
		entry["renewal_verified_at"] = t
	}
	entry["renewal_state"] = status.RenewalState
	if status.RecoveryStage != "" {
		entry["recovery_stage"] = status.RecoveryStage
	}
	if t, valid := jsonSafeTimestamp(status.AccessTokenExpiresAt); valid && !t.IsZero() {
		entry["access_token_expires_at"] = t
	}
	if t, valid := jsonSafeTimestamp(status.NextRefreshAfter); valid && !t.IsZero() {
		entry["next_refresh_after"] = t
	}
	if status.RefreshError != nil {
		entry["refresh_error"] = status.RefreshError
	}
	if status.NextAction != "" {
		entry["next_action"] = status.NextAction
	}
}
