package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type patchAuthFileFieldsRequest struct {
	StreamFunctionCallArguments *bool                     `json:"stream_function_call_arguments"`
	ModelAliases                json.RawMessage           `json:"model_aliases"`
	LegacyModelAliases          json.RawMessage           `json:"model-aliases"`
	Name                        string                    `json:"name"`
	Names                       []string                  `json:"names"`
	Fields                      json.RawMessage           `json:"fields"`
	Prefix                      *string                   `json:"prefix"`
	RoutingAlias                *string                   `json:"routing_alias"`
	ProxyURL                    *string                   `json:"proxy_url"`
	BaseURL                     *string                   `json:"base_url"`
	Headers                     map[string]string         `json:"headers"`
	Priority                    *int                      `json:"priority"`
	Weight                      credentialWeightPatch     `json:"weight"`
	ErrorRules                  authFileErrorRulesPatch   `json:"request_scoped_errors"`
	LegacyErrorRules            authFileErrorRulesPatch   `json:"request-scoped-errors"`
	Note                        *string                   `json:"note"`
	UsingAPI                    *bool                     `json:"using_api"`
	Websockets                  *bool                     `json:"websockets"`
	LoginMethod                 *string                   `json:"login_method"`
	API798URL                   *string                   `json:"api798_url"`
	CodexFingerprintMode        *string                   `json:"codex_fingerprint_mode"`
	ImageGeneration             codexImageGenerationPatch `json:"disable-image-generation"`
	LegacyImageGeneration       codexImageGenerationPatch `json:"disable_image_generation"`
	tierPatch
}

type authFileFieldValues struct {
	routingOwner                routingOwner
	routingRevision             string
	streamFunctionCallArguments *bool
	modelAliases                *[]config.OAuthModelAlias
	regionPolicies              map[string]any
	prefix                      *string
	routingAlias                *string
	proxyURL                    *string
	proxyBinding                map[string]any
	proxyBindingSet             bool
	baseURL                     *string
	xaiCatalogSources           *[]string
	xaiModelRoutes              *[]config.XAIModelRoute
	headers                     map[string]string
	headersSet                  bool
	priority                    *int
	prioritySet                 bool
	weight                      *int
	weightSet                   bool
	errorRules                  authFileErrorRulesPatch
	note                        *string
	usingAPI                    *bool
	websockets                  *bool
	excludedModels              []string
	excludedSet                 bool
	disableCooling              *bool
	loginMethod                 *chatgptwebauth.LoginMethod
	api798URL                   *string
	codexFingerprintMode        *codexauth.FingerprintMode
	legacyHeaderOps             bool
	tiers                       tierPatch
	imageGeneration             codexImageGenerationPatch
}

type authFileFieldPatchFailure struct {
	Name   string `json:"name"`
	Status int    `json:"status"`
	Error  string `json:"error"`
}

// PatchAuthFileFields updates editable fields of one or more auth files.
func (h *Handler) PatchAuthFileFields(c *gin.Context) {
	if h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}

	var req patchAuthFileFieldsRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}

	if len(req.Fields) > 0 {
		h.patchAuthFileFieldsBatch(c, &req)
		return
	}
	if len(req.Names) > 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "fields is required"})
		return
	}
	h.patchAuthFileFieldsLegacy(c, &req)
}

func (h *Handler) patchAuthFileFieldsLegacy(c *gin.Context, req *patchAuthFileFieldsRequest) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}

	targetAuth, status, message := h.resolveAuthFileFieldPatchTarget(name)
	if targetAuth == nil {
		c.JSON(status, gin.H{"error": message})
		return
	}
	if req.StreamFunctionCallArguments != nil && !strings.EqualFold(targetAuth.Provider, "vertex") {
		c.JSON(400, gin.H{"error": "stream_function_call_arguments requires Vertex"})
		return
	}
	if (req.UsingAPI != nil || req.Websockets != nil) && !strings.EqualFold(strings.TrimSpace(targetAuth.Provider), "xai") {
		c.JSON(http.StatusBadRequest, gin.H{"error": "using_api and websockets are only supported for xai auth files"})
		return
	}

	values := authFileFieldValues{
		prefix:                      req.Prefix,
		routingAlias:                req.RoutingAlias,
		proxyURL:                    req.ProxyURL,
		baseURL:                     req.BaseURL,
		note:                        req.Note,
		usingAPI:                    req.UsingAPI,
		websockets:                  req.Websockets,
		streamFunctionCallArguments: req.StreamFunctionCallArguments,
		api798URL:                   req.API798URL,
		legacyHeaderOps:             true,
		weight:                      req.Weight.value,
		weightSet:                   req.Weight.set,
		errorRules:                  req.ErrorRules,
	}
	rawAliases := req.ModelAliases
	if rawAliases == nil {
		rawAliases = req.LegacyModelAliases
	}
	if rawAliases != nil {
		aliases, err := coreauth.DecodeCredentialModelAliases(rawAliases)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		values.modelAliases = &aliases
	}
	if req.ImageGeneration.set && req.LegacyImageGeneration.set {
		c.JSON(http.StatusBadRequest, gin.H{"error": "duplicate disable-image-generation setting"})
		return
	}
	values.tiers = req.tierPatch
	values.imageGeneration = req.ImageGeneration
	if req.LegacyImageGeneration.set {
		values.imageGeneration = req.LegacyImageGeneration
	}
	if !values.errorRules.set {
		values.errorRules = req.LegacyErrorRules
	}
	if req.CodexFingerprintMode != nil {
		mode, ok := codexauth.NormalizeFingerprintMode(*req.CodexFingerprintMode)
		if !ok {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid codex_fingerprint_mode"})
			return
		}
		values.codexFingerprintMode = &mode
	}
	if req.LoginMethod != nil {
		method, errNormalize := chatgptwebauth.NormalizeLoginMethod(chatgptwebauth.LoginMethod(*req.LoginMethod))
		if errNormalize != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid login_method"})
			return
		}
		values.loginMethod = &method
	}
	if len(req.Headers) > 0 {
		values.headers = req.Headers
		values.headersSet = true
	}
	if req.Priority != nil {
		values.prioritySet = true
		if *req.Priority != 0 {
			priority := *req.Priority
			values.priority = &priority
		}
	}
	if !values.hasFields() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "no fields to update"})
		return
	}
	if !values.hasNonHeaderFields() && !legacyAuthHeadersWouldChange(targetAuth, values.headers) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "no fields to update"})
		return
	}
	if errValidate := validateBatchAuthFileFields(targetAuth, values); errValidate != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errValidate.Error()})
		return
	}

	updated, status, message := h.updateAuthFileFields(c.Request.Context(), targetAuth, values)
	if updated == nil {
		c.JSON(status, gin.H{"error": message})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (h *Handler) patchAuthFileFieldsBatch(c *gin.Context, req *patchAuthFileFieldsRequest) {
	values, errDecode := decodeAuthFileFieldValues(req.Fields)
	if errDecode != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errDecode.Error()})
		return
	}

	names := dedupeAuthFilePatchNames(req.Names)
	if len(names) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "names is required"})
		return
	}

	ctx := c.Request.Context()
	files := make([]string, 0, len(names))
	failed := make([]authFileFieldPatchFailure, 0)
	matched := 0
	for _, name := range names {
		targetAuth, status, message := h.resolveAuthFileFieldPatchTarget(name)
		if targetAuth == nil {
			failed = append(failed, authFileFieldPatchFailure{Name: name, Status: status, Error: message})
			continue
		}
		matched++
		if errValidate := validateBatchAuthFileFields(targetAuth, values); errValidate != nil {
			failed = append(failed, authFileFieldPatchFailure{Name: name, Status: http.StatusBadRequest, Error: errValidate.Error()})
			continue
		}
		updated, status, message := h.updateAuthFileFields(ctx, targetAuth, values)
		if updated == nil {
			failed = append(failed, authFileFieldPatchFailure{Name: name, Status: status, Error: message})
			continue
		}
		files = append(files, name)
	}

	response := gin.H{
		"status":  "ok",
		"matched": matched,
		"updated": len(files),
		"files":   files,
		"failed":  failed,
	}
	if len(failed) > 0 {
		response["status"] = "partial"
		c.JSON(http.StatusMultiStatus, response)
		return
	}
	c.JSON(http.StatusOK, response)
}

func decodeAuthFileFieldValues(raw json.RawMessage) (authFileFieldValues, error) {
	var fields map[string]json.RawMessage
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return authFileFieldValues{}, errors.New("fields must be an object")
	}
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return authFileFieldValues{}, errors.New("fields must be an object")
	}

	values := authFileFieldValues{}
	for name, value := range fields {
		switch name {
		case "routing_alias":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid routing_alias")
			}
			values.routingAlias = &decoded
		case "prefix":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid prefix")
			}
			values.prefix = &decoded
		case "proxy_url":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid proxy_url")
			}
			values.proxyURL = &decoded
		case "proxy_binding":
			values.proxyBindingSet = true
			if err := json.Unmarshal(value, &values.proxyBinding); err != nil {
				return authFileFieldValues{}, errors.New("invalid proxy_binding")
			}
			if values.proxyBinding != nil && !validEditableProxyBinding(values.proxyBinding) {
				return authFileFieldValues{}, errors.New("invalid proxy_binding: expected a versioned node reference or direct binding")
			}
		case "headers":
			var decoded map[string]string
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid headers")
			}
			normalized, errNormalize := normalizeReplacementAuthHeaders(decoded)
			if errNormalize != nil {
				return authFileFieldValues{}, errNormalize
			}
			values.headers = normalized
			values.headersSet = true
		case "priority":
			values.prioritySet = true
			if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				values.priority = nil
				continue
			}
			var decoded int
			if err := json.Unmarshal(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid priority")
			}
			values.priority = &decoded
		case "weight":
			var patch credentialWeightPatch
			if err := json.Unmarshal(value, &patch); err != nil {
				return authFileFieldValues{}, err
			}
			values.weight, values.weightSet = patch.value, patch.set
		case "request_scoped_errors", "request-scoped-errors":
			var patch authFileErrorRulesPatch
			if err := json.Unmarshal(value, &patch); err != nil {
				return authFileFieldValues{}, err
			}
			// Validate both aliases; the canonical key wins even when null.
			if _, canonical := fields["request_scoped_errors"]; name == "request_scoped_errors" || !canonical {
				values.errorRules = patch
			}
		case "note":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid note")
			}
			values.note = &decoded
		case "using_api":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid using_api")
			}
			values.usingAPI = &decoded
		case "base_url":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid base_url")
			}
			values.baseURL = &decoded
		case "xai_model_catalog_sources":
			var decoded []string
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid xai_model_catalog_sources")
			}
			normalized, err := config.NormalizeXAICatalogSources(decoded)
			if err != nil {
				return authFileFieldValues{}, err
			}
			values.xaiCatalogSources = &normalized
		case "xai_model_routes":
			var decoded []config.XAIModelRoute
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid xai_model_routes")
			}
			normalized, err := config.NormalizeXAIModelRoutes(decoded)
			if err != nil {
				return authFileFieldValues{}, err
			}
			values.xaiModelRoutes = &normalized
		case "stream_function_call_arguments":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid stream_function_call_arguments")
			}
			values.streamFunctionCallArguments = &decoded
		case coreauth.TierPolicyField:
			values.tiers.Policy = value
		case coreauth.TierModelsField:
			values.tiers.Models = value
		case coreauth.CodexImageGenerationField, coreauth.CodexImageGenerationAttributeKey:
			if err := json.Unmarshal(value, &values.imageGeneration); err != nil {
				return authFileFieldValues{}, err
			}
		case "websockets":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid websockets")
			}
			values.websockets = &decoded
		case "model_aliases", "model-aliases":
			if name == "model-aliases" && fields["model_aliases"] != nil {
				continue
			}
			aliases, err := coreauth.DecodeCredentialModelAliases(value)
			if err != nil {
				return authFileFieldValues{}, err
			}
			values.modelAliases = &aliases
		case "excluded_models":
			var decoded []string
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid excluded_models")
			}
			values.excludedModels = decoded
			values.excludedSet = true
		case "disable_cooling":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid disable_cooling")
			}
			values.disableCooling = &decoded
		case "login_method":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid login_method")
			}
			method, errNormalize := chatgptwebauth.NormalizeLoginMethod(chatgptwebauth.LoginMethod(decoded))
			if errNormalize != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid login_method")
			}
			values.loginMethod = &method
		case "api798_url":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid api798_url")
			}
			values.api798URL = &decoded
		case config.CodexTimeContextMetadataKey, config.WebRegionMetadataKey, config.ProxyRegionMetadataKey:
			var policy any
			if err := json.Unmarshal(value, &policy); err != nil {
				return values, err
			}
			if policy != nil {
				if name == config.ProxyRegionMetadataKey {
					if _, err := config.ReadProxyRegion(policy); err != nil {
						return values, err
					}
				} else if name == config.CodexTimeContextMetadataKey {
					if _, err := config.EffectiveCodexTimeContext(config.CodexTimeContextConfig{}, policy); err != nil {
						return values, err
					}
				} else {
					if _, err := config.ApplyWebRegionOverride(config.ChatGPTWebConfig{}, policy); err != nil {
						return values, err
					}
				}
			}
			if values.regionPolicies == nil {
				values.regionPolicies = map[string]any{}
			}
			values.regionPolicies[name] = policy
		case codexauth.FingerprintModeMetadataKey:
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid codex_fingerprint_mode")
			}
			mode, ok := codexauth.NormalizeFingerprintMode(decoded)
			if !ok {
				return authFileFieldValues{}, fmt.Errorf("invalid codex_fingerprint_mode")
			}
			values.codexFingerprintMode = &mode
		default:
			return authFileFieldValues{}, fmt.Errorf("unsupported field %q", name)
		}
	}
	if !values.hasFields() {
		return authFileFieldValues{}, errors.New("no fields to update")
	}
	return values, nil
}

func decodeNonNullAuthField(raw json.RawMessage, target any) error {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return errors.New("null is not allowed")
	}
	return json.Unmarshal(raw, target)
}

func (v authFileFieldValues) hasFields() bool {
	return len(v.regionPolicies) > 0 || v.proxyBindingSet || v.routingAlias != nil || v.prefix != nil || v.proxyURL != nil || v.baseURL != nil || v.xaiCatalogSources != nil || v.xaiModelRoutes != nil || v.headersSet || v.prioritySet || v.weightSet || v.note != nil ||
		v.usingAPI != nil || v.streamFunctionCallArguments != nil || v.websockets != nil || v.excludedSet || v.modelAliases != nil || v.disableCooling != nil ||
		v.loginMethod != nil || v.api798URL != nil || v.codexFingerprintMode != nil || v.errorRules.set || v.imageGeneration.set || v.tiers.set()
}

func (v authFileFieldValues) hasNonHeaderFields() bool {
	return len(v.regionPolicies) > 0 || v.proxyBindingSet || v.routingAlias != nil || v.prefix != nil || v.proxyURL != nil || v.baseURL != nil || v.xaiCatalogSources != nil || v.xaiModelRoutes != nil || v.prioritySet || v.weightSet || v.note != nil || v.usingAPI != nil ||
		v.streamFunctionCallArguments != nil || v.websockets != nil || v.excludedSet || v.modelAliases != nil || v.disableCooling != nil || v.loginMethod != nil ||
		v.api798URL != nil || v.codexFingerprintMode != nil || v.errorRules.set || v.imageGeneration.set || v.tiers.set()
}

func validateBatchAuthFileFields(auth *coreauth.Auth, values authFileFieldValues) error {
	if values.modelAliases != nil && !coreauth.SupportsOAuthModelAliases(auth) {
		return errors.New("model_aliases requires an OAuth credential with model alias support")
	}
	if values.headersSet {
		if err := validateUserAgentHeader(values.headers); err != nil {
			return err
		}
	}
	if values.routingAlias != nil {
		if _, err := coreauth.NormalizeCredentialRoutingAlias(*values.routingAlias); err != nil {
			return err
		}
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	if values.tiers.set() {
		if provider != "codex" || auth.Attributes["config_id"] != "" {
			return errors.New("service tier policies require Codex auth files")
		}
		if err := values.tiers.merge(&config.ServiceTierSettings{}); err != nil {
			return err
		}
	}
	if values.imageGeneration.set && (provider != "codex" || auth.Attributes["config_id"] != "") {
		return errors.New("disable-image-generation is only supported for Codex auth files")
	}
	if (values.xaiCatalogSources != nil || values.xaiModelRoutes != nil) && provider != "xai" {
		return errors.New("Grok model sources and routes are only supported for xai auth files")
	}
	if values.baseURL != nil {
		if provider != "xai" && provider != "codex" {
			return errors.New("base_url is only supported for codex and xai auth files")
		}
		if _, err := config.NormalizeXAIBaseURL(*values.baseURL); err != nil {
			return err
		}
	}
	if values.usingAPI != nil && provider != "xai" {
		return errors.New("using_api is only supported for xai auth files")
	}
	if values.streamFunctionCallArguments != nil && provider != "vertex" {
		return errors.New("stream_function_call_arguments is only supported for vertex auth files")
	}
	if values.websockets != nil && provider != "xai" && provider != "codex" {
		return errors.New("websockets is only supported for codex and xai auth files")
	}
	if values.codexFingerprintMode != nil {
		if provider != "codex" {
			return errors.New("codex_fingerprint_mode is only supported for codex auth files")
		}
		if codexAuthUsesAPIKeyCredential(auth) {
			return errors.New("codex_fingerprint_mode is not supported for codex api-key auth files")
		}
	}
	for key := range values.regionPolicies {
		if key == config.CodexTimeContextMetadataKey && provider != "codex" || key == config.WebRegionMetadataKey && provider != "chatgpt-web" {
			return errors.New("region policy does not match credential provider")
		}
	}
	if values.loginMethod == nil && values.api798URL == nil {
		return nil
	}
	if provider != chatgptwebauth.Provider {
		return errors.New("login_method and api798_url are only supported for chatgpt-web auth files")
	}
	credential, errParse := chatgptwebauth.ParseCredential(auth.Metadata)
	if errParse != nil {
		return errors.New("chatgpt web credential is invalid")
	}
	if values.loginMethod != nil {
		credential.LoginMethod = *values.loginMethod
	}
	if values.api798URL != nil {
		credential.API798URL = *values.api798URL
	}
	method, errNormalize := chatgptwebauth.NormalizeLoginMethod(credential.LoginMethod)
	if errNormalize != nil {
		return errors.New("invalid login_method")
	}
	credential.LoginMethod = method
	if credential.API798URL != "" {
		if errValidate := chatgptwebauth.ValidateAPI798URL(credential.API798URL, credential.Email); errValidate != nil {
			return errors.New("invalid api798_url")
		}
	}
	if method != chatgptwebauth.LoginMethodAuto {
		if _, errResolve := chatgptwebauth.ResolveLoginMethod(credential, false); errResolve != nil {
			if resolutionError, ok := errResolve.(*chatgptwebauth.LoginMethodResolutionError); ok {
				return errors.New(resolutionError.Message)
			}
			return errors.New("selected login method is unavailable")
		}
	}
	return nil
}

func (h *Handler) updateAuthFileFields(ctx context.Context, auth *coreauth.Auth, values authFileFieldValues) (*coreauth.Auth, int, string) {
	owner := h.routingSnapshot()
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
	if hook := h.authStatusHookSnapshot(); hook != nil {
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

func (h *Handler) resolveAuthFileFieldPatchTarget(name string) (*coreauth.Auth, int, string) {
	auth := h.findManagedAuth(name)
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
		retired, errCheck := h.isRetiredGeminiCLIManagedFile(name)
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
