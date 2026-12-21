package management

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"time"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (op credentialOperation) updateAuthFileFields(ctx context.Context, auth *coreauth.Auth, values authFileFieldValues) (*coreauth.Auth, int, string) {
	h := op.handler
	owner := op.owner
	if owner.manager == nil || values.routingOwner.manager != nil && owner != values.routingOwner {
		return nil, 409, "credential manager changed"
	}
	unlockDependency, errDependencyLock := h.chatGPTWebDependencyMu.lock(ctx)
	if errDependencyLock != nil {
		return nil, http.StatusRequestTimeout, fmt.Sprintf("failed to lock credential dependencies: %v", errDependencyLock)
	}
	defer unlockDependency()
	lockedCtx, unlockAuth, errLock := owner.manager.LockAuthMutation(ctx, auth)
	if errLock != nil {
		return nil, http.StatusInternalServerError, fmt.Sprintf("failed to lock auth: %v", errLock)
	}
	current, exists := owner.manager.GetByID(auth.ID)
	if !exists || current == nil {
		unlockAuth()
		return nil, http.StatusNotFound, "auth file not found"
	}
	if values.routingRevision != "" && (owner.generation != h.routingBoard.generation.Load() || coreauth.RoutingRevision(current) != values.routingRevision || current.Index != auth.Index || current.Attributes["config_id"] != "") {
		unlockAuth()
		return nil, http.StatusConflict, "credential routing changed"
	}
	if errValidate := validateBatchAuthFileFields(current, values); errValidate != nil {
		unlockAuth()
		return nil, http.StatusBadRequest, errValidate.Error()
	}
	if coreauth.ChatGPTWebAuthRetainedForDependents(current) {
		unlockAuth()
		return nil, http.StatusConflict, "credential is retained for Web dependents; restore it before editing"
	}
	if values.routingAlias != nil {
		alias, _ := coreauth.NormalizeCredentialRoutingAlias(*values.routingAlias)
		if alias != "" && alias != coreauth.CredentialRoutingAlias(current) {
			found, errTarget := owner.manager.ResolveCredentialTarget(alias)
			var targetError *coreauth.Error
			missing := errors.As(errTarget, &targetError) && targetError.Code == "credential_target_not_found"
			if !missing && (found == nil || found.ID != current.ID) {
				unlockAuth()
				return nil, http.StatusConflict, "routing alias is already in use"
			}
		}
	}
	updatedCandidate := current.Clone()
	h.applyAuthFileFieldValues(updatedCandidate, values)
	updatedCandidate.UpdatedAt = time.Now()

	var (
		updated      *coreauth.Auth
		currentMatch bool
		errUpdate    error
	)
	if owner.generation != h.routingBoard.generation.Load() {
		unlockAuth()
		return nil, 409, "credential manager changed"
	}
	if strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey]) != "" && owner.manager.SupportsSourceConditionalSave() {
		updated, currentMatch, errUpdate = owner.manager.UpdateIfCurrentSourceHash(lockedCtx, current, updatedCandidate)
	} else {
		updated, currentMatch, errUpdate = owner.manager.UpdateIfCurrent(lockedCtx, current, updatedCandidate)
	}
	unlockAuth()
	unlockDependency()
	if errUpdate != nil {
		if errors.Is(errUpdate, coreauth.ErrRetiredGeminiCLIAuthReadOnly) {
			return nil, http.StatusGone, errGeminiCLIAuthGone.Error()
		}
		if outcome, explicit := coreauth.SaveOutcomeFromError(errUpdate); explicit && outcome == coreauth.SaveOutcomeRolledBack {
			return nil, http.StatusConflict, "auth file changed while fields were being updated"
		}
		return nil, http.StatusInternalServerError, fmt.Sprintf("failed to update auth: %v", errUpdate)
	}
	if !currentMatch || updated == nil {
		return nil, http.StatusConflict, "auth file changed while fields were being updated"
	}
	if hook := h.credentialHooks().statusChanged; hook != nil {
		hook(ctx, updated.Clone())
	}
	return updated, http.StatusOK, ""
}

func (h *Handler) applyAuthFileFieldValues(auth *coreauth.Auth, values authFileFieldValues) {
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	if auth.Attributes == nil {
		auth.Attributes = make(map[string]string)
	}

	values.tiers.apply(auth)
	values.imageGeneration.apply(auth)
	if values.prefix != nil {
		value := strings.TrimSpace(*values.prefix)
		auth.Prefix = value
		setOrDeleteAuthString(auth, "prefix", value)
	}
	if values.routingAlias != nil {
		value, _ := coreauth.NormalizeCredentialRoutingAlias(*values.routingAlias)
		setOrDeleteAuthString(auth, coreauth.RoutingAliasMetadataKey, value)
	}
	if values.proxyURL != nil {
		value := strings.TrimSpace(*values.proxyURL)
		auth.ProxyURL = value
		setOrDeleteAuthString(auth, "proxy_url", value)
	}
	if values.proxyBindingSet {
		if values.proxyBinding == nil {
			delete(auth.Metadata, coreauth.ProxyBindingMemoryKey)
		} else {
			auth.Metadata[coreauth.ProxyBindingMemoryKey] = values.proxyBinding
		}
	}
	if values.headersSet {
		if values.legacyHeaderOps {
			mergeAuthHeaders(auth, values.headers)
		} else {
			replaceAuthHeaders(auth, values.headers)
		}
	}
	if values.prioritySet {
		if values.priority == nil {
			delete(auth.Metadata, "priority")
			delete(auth.Attributes, "priority")
		} else {
			auth.Metadata["priority"] = *values.priority
			auth.Attributes["priority"] = strconv.Itoa(*values.priority)
		}
	}
	if values.note != nil {
		setOrDeleteAuthString(auth, "note", strings.TrimSpace(*values.note))
	}
	if values.weightSet {
		if values.weight == nil {
			delete(auth.Metadata, coreauth.AttributeWeight)
			delete(auth.Attributes, coreauth.AttributeWeight)
		} else {
			auth.Metadata[coreauth.AttributeWeight] = *values.weight
			auth.Attributes[coreauth.AttributeWeight] = strconv.Itoa(*values.weight)
		}
	}
	if values.usingAPI != nil {
		auth.Metadata["using_api"] = *values.usingAPI
		auth.Attributes["using_api"] = strconv.FormatBool(*values.usingAPI)
		// Translate older clients' endpoint toggle into the authoritative URL.
		if values.baseURL == nil {
			mode := "cli"
			if *values.usingAPI {
				mode = "api"
			}
			baseURL, _ := config.XAIBaseURLForMode(mode)
			setOrDeleteAuthString(auth, "base_url", baseURL)
		}
	}
	if values.baseURL != nil {
		baseURL, _ := config.NormalizeXAIBaseURL(*values.baseURL)
		// Keep an empty metadata value so typed token storage cannot resurrect
		// its previous URL while merging the edited credential for persistence.
		auth.Metadata["base_url"] = baseURL
		if baseURL == "" {
			delete(auth.Attributes, "base_url")
		} else {
			auth.Attributes["base_url"] = baseURL
		}
		if strings.EqualFold(strings.TrimSpace(auth.Provider), "xai") {
			cliURL, _ := config.XAIBaseURLForMode("cli")
			usingAPI := baseURL != "" && baseURL != cliURL
			auth.Metadata["using_api"] = usingAPI
			auth.Attributes["using_api"] = strconv.FormatBool(usingAPI)
		}
	}
	if values.xaiCatalogSources != nil {
		auth.Metadata["xai_model_catalog_sources"] = *values.xaiCatalogSources
	}
	if values.xaiModelRoutes != nil {
		auth.Metadata["xai_model_routes"] = *values.xaiModelRoutes
	}
	if values.errorRules.set {
		delete(auth.Metadata, "request_scoped_errors")
		delete(auth.Metadata, "request-scoped-errors")
		if values.errorRules.value != nil {
			auth.Metadata["request_scoped_errors"] = values.errorRules.value
		}
	}
	if values.streamFunctionCallArguments != nil {
		auth.Metadata["stream_function_call_arguments"] = *values.streamFunctionCallArguments
		auth.Attributes["stream_function_call_arguments"] = strconv.FormatBool(*values.streamFunctionCallArguments)
	}
	if values.websockets != nil {
		auth.Metadata["websockets"] = *values.websockets
		auth.Attributes["websockets"] = strconv.FormatBool(*values.websockets)
	}
	if values.codexFingerprintMode != nil {
		mode := string(*values.codexFingerprintMode)
		auth.Metadata[codexauth.FingerprintModeMetadataKey] = mode
		auth.Attributes[codexauth.FingerprintModeMetadataKey] = mode
	}
	for key, value := range values.regionPolicies {
		if value == nil {
			delete(auth.Metadata, key)
		} else {
			auth.Metadata[key] = value
		}
	}
	if values.modelAliases != nil {
		auth.SetCredentialModelAliases(*values.modelAliases)
	}
	if values.excludedSet {
		models := config.NormalizeExcludedModels(values.excludedModels)
		delete(auth.Metadata, "excluded-models")
		if len(models) == 0 {
			delete(auth.Metadata, "excluded_models")
		} else {
			auth.Metadata["excluded_models"] = models
		}
		delete(auth.Attributes, "excluded_models")
		delete(auth.Attributes, "excluded_models_hash")
		authKind := strings.TrimSpace(auth.Attributes["auth_kind"])
		if authKind == "" {
			if metadataKind, ok := auth.Metadata["auth_kind"].(string); ok {
				authKind = strings.TrimSpace(metadataKind)
			}
		}
		if authKind == "" {
			authKind = "oauth"
			if strings.TrimSpace(auth.Attributes["api_key"]) != "" {
				authKind = "apikey"
			}
		}
		if cfg := h.currentConfig(); cfg != nil {
			synthesizer.ApplyAuthExcludedModelsMeta(auth, cfg, models, authKind)
		} else if len(models) > 0 {
			auth.Attributes["excluded_models"] = strings.Join(models, ",")
		}
	}
	if values.disableCooling != nil {
		auth.Metadata["disable_cooling"] = *values.disableCooling
		auth.Attributes["disable_cooling"] = strconv.FormatBool(*values.disableCooling)
	}
	if values.loginMethod != nil || values.api798URL != nil {
		if values.loginMethod != nil {
			auth.Metadata["login_method"] = string(*values.loginMethod)
		}
		if values.api798URL != nil {
			if *values.api798URL == "" {
				delete(auth.Metadata, "api798_url")
			} else {
				auth.Metadata["api798_url"] = *values.api798URL
			}
		}
	}
}

func setOrDeleteAuthString(auth *coreauth.Auth, name, value string) {
	if value == "" {
		delete(auth.Metadata, name)
		delete(auth.Attributes, name)
		return
	}
	auth.Metadata[name] = value
	auth.Attributes[name] = value
}

func mergeAuthHeaders(auth *coreauth.Auth, updates map[string]string) {
	headers := coreauth.ExtractCustomHeadersFromMetadata(auth.Metadata)
	if headers == nil {
		headers = make(map[string]string)
	}
	for rawName, rawValue := range updates {
		name := strings.TrimSpace(rawName)
		if name == "" {
			continue
		}
		value := strings.TrimSpace(rawValue)
		if value == "" {
			delete(headers, name)
			delete(auth.Attributes, "header:"+name)
			continue
		}
		headers[name] = value
		auth.Attributes["header:"+name] = value
	}
	writeAuthHeaders(auth, headers)
}

func legacyAuthHeadersWouldChange(auth *coreauth.Auth, updates map[string]string) bool {
	headers := coreauth.ExtractCustomHeadersFromMetadata(auth.Metadata)
	for rawName, rawValue := range updates {
		name := strings.TrimSpace(rawName)
		if name == "" {
			continue
		}
		value := strings.TrimSpace(rawValue)
		attributeValue, attributeExists := auth.Attributes["header:"+name]
		if value == "" {
			if _, exists := headers[name]; exists || attributeExists {
				return true
			}
			continue
		}
		metadataValue, metadataExists := headers[name]
		if !metadataExists || metadataValue != value || !attributeExists || attributeValue != value {
			return true
		}
	}
	return false
}

func normalizeReplacementAuthHeaders(headers map[string]string) (map[string]string, error) {
	if err := validateUserAgentHeader(headers); err != nil {
		return nil, err
	}
	normalized := make(map[string]string, len(headers))
	seen := make(map[string]struct{}, len(headers))
	for rawName, rawValue := range headers {
		name := strings.TrimSpace(rawName)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if _, exists := seen[key]; exists {
			return nil, fmt.Errorf("duplicate header %q", name)
		}
		seen[key] = struct{}{}
		normalized[name] = strings.TrimSpace(rawValue)
	}
	return normalized, nil
}

func replaceAuthHeaders(auth *coreauth.Auth, replacements map[string]string) {
	for name := range auth.Attributes {
		if strings.HasPrefix(name, "header:") {
			delete(auth.Attributes, name)
		}
	}
	headers := make(map[string]string, len(replacements))
	for rawName, rawValue := range replacements {
		name := strings.TrimSpace(rawName)
		value := strings.TrimSpace(rawValue)
		if name == "" || value == "" {
			continue
		}
		headers[name] = value
		auth.Attributes["header:"+name] = value
	}
	writeAuthHeaders(auth, headers)
}

func writeAuthHeaders(auth *coreauth.Auth, headers map[string]string) {
	if len(headers) == 0 {
		delete(auth.Metadata, "headers")
		return
	}
	metadata := make(map[string]any, len(headers))
	for name, value := range headers {
		metadata[name] = value
	}
	auth.Metadata["headers"] = metadata
}

func dedupeAuthFilePatchNames(names []string) []string {
	seen := make(map[string]struct{}, len(names))
	result := make([]string, 0, len(names))
	for _, rawName := range names {
		name := strings.TrimSpace(rawName)
		if name == "" {
			continue
		}
		key := name
		if runtime.GOOS == "windows" {
			key = strings.ToLower(key)
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, name)
	}
	return result
}

func (op credentialOperation) resolveAuthFileFieldPatchTarget(name string) (*coreauth.Auth, int, string) {
	h := op.handler
	auth := op.findManagedAuth(name)
	if auth != nil {
		if coreauth.ChatGPTWebAuthRetainedForDependents(auth) {
			return nil, http.StatusConflict, "credential is retained for Web dependents; restore it before editing"
		}
		if !isRuntimeOnlyAuth(auth) {
			retired, errCheck := h.authBackedByRetiredGeminiCLIFile(auth)
			if errCheck != nil {
				return nil, http.StatusServiceUnavailable, "unable to verify auth file"
			}
			if retired {
				return nil, http.StatusGone, errGeminiCLIAuthGone.Error()
			}
			if backingName, managed := h.managedAuthBackingFileName(auth); managed && !isTopLevelManagedAuthName(backingName) {
				return nil, http.StatusBadRequest, errInvalidAuthFileName.Error()
			}
		}
		return auth, http.StatusOK, ""
	}

	if strings.HasSuffix(strings.ToLower(strings.TrimSpace(name)), ".json") {
		retired, errCheck := op.isRetiredGeminiCLIManagedFile(name)
		if errCheck != nil {
			switch {
			case errors.Is(errCheck, errInvalidAuthFileName):
				return nil, http.StatusBadRequest, errInvalidAuthFileName.Error()
			case errors.Is(errCheck, fs.ErrNotExist):
				return nil, http.StatusNotFound, "auth file not found"
			default:
				return nil, http.StatusServiceUnavailable, "unable to verify auth file"
			}
		}
		if retired {
			return nil, http.StatusGone, errGeminiCLIAuthGone.Error()
		}
		normalizedName, errNormalize := normalizeManagedAuthFileName(name)
		if errNormalize == nil && !isTopLevelManagedAuthName(normalizedName) {
			return nil, http.StatusBadRequest, errInvalidAuthFileName.Error()
		}
	}
	return nil, http.StatusNotFound, "auth file not found"
}
