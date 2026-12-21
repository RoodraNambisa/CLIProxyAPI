package management

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type patchAuthFileFieldsRequest struct {
	CredentialRevision          credentialRevision        `json:"credential_revision"`
	CredentialRevisions         credentialRevisions       `json:"credential_revisions"`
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
	credentialRevision          string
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
	h.credentialOperation().patchAuthFileFields(c)
}

func (op credentialOperation) patchAuthFileFields(c *gin.Context) {
	if op.owner.manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}

	var req patchAuthFileFieldsRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}

	if (len(req.Fields) > 0 && req.CredentialRevision != "") || (len(req.Fields) == 0 && req.CredentialRevisions != nil) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid credential revision"})
		return
	}
	if len(req.Fields) > 0 {
		op.patchAuthFileFieldsBatch(c, &req)
		return
	}
	if len(req.Names) > 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "fields is required"})
		return
	}
	op.patchAuthFileFieldsLegacy(c, &req)
}

func (op credentialOperation) patchAuthFileFieldsLegacy(c *gin.Context, req *patchAuthFileFieldsRequest) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}

	targetAuth, status, message := op.resolveAuthFileFieldPatchTarget(name)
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
	values.credentialRevision = string(req.CredentialRevision)
	if errValidate := validateBatchAuthFileFields(targetAuth, values); errValidate != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errValidate.Error()})
		return
	}

	updated, status, message := op.updateAuthFileFields(c.Request.Context(), targetAuth, values)
	if updated == nil {
		c.JSON(status, gin.H{"error": message})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (op credentialOperation) patchAuthFileFieldsBatch(c *gin.Context, req *patchAuthFileFieldsRequest) {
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
	if !req.CredentialRevisions.covers(names) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "credential revisions must match all names"})
		return
	}
	files := make([]string, 0, len(names))
	failed := make([]authFileFieldPatchFailure, 0)
	matched := 0
	for _, name := range names {
		targetAuth, status, message := op.resolveAuthFileFieldPatchTarget(name)
		if targetAuth == nil {
			failed = append(failed, authFileFieldPatchFailure{Name: name, Status: status, Error: message})
			continue
		}
		matched++
		if errValidate := validateBatchAuthFileFields(targetAuth, values); errValidate != nil {
			failed = append(failed, authFileFieldPatchFailure{Name: name, Status: http.StatusBadRequest, Error: errValidate.Error()})
			continue
		}
		values.credentialRevision = req.CredentialRevisions[name]
		updated, status, message := op.updateAuthFileFields(ctx, targetAuth, values)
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
