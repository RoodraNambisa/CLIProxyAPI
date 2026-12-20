package management

import (
	"context"
	"errors"
	"net/http"
	"os"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
)

// persist saves the current in-memory config to disk.
func (h *Handler) persist(c *gin.Context) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.persistLocked(c)
}

// persistLocked saves the current in-memory config to disk.
// It expects the caller to hold h.mu.
func (h *Handler) persistLocked(c *gin.Context) bool {
	if errMeta := h.cfg.ValidateMetaKeys(); errMeta != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errMeta.Error()})
		return false
	}
	if errKeys := h.cfg.ValidateXAIKeys(); errKeys != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errKeys.Error()})
		return false
	}
	if errNetwork := h.cfg.ValidateNetwork(); errNetwork != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errNetwork.Error()})
		return false
	}
	if errWeight := h.cfg.ValidateCredentialWeights(); errWeight != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errWeight.Error()})
		return false
	}
	if errRetry := h.cfg.ValidateCredentialRequestRetries(); errRetry != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRetry.Error()})
		return false
	}
	if errRules := h.cfg.ValidateRequestScopedErrorRules(); errRules != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRules.Error()})
		return false
	}
	if errModels := h.cfg.ValidateModelContextLengths(); errModels != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errModels.Error()})
		return false
	}
	if errThinking := h.cfg.ValidateModelThinking(); errThinking != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errThinking.Error()})
		return false
	}
	if errModalities := h.cfg.ValidateModelInputModalities(); errModalities != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errModalities.Error()})
		return false
	}
	return h.persistConfigDraftLocked(c, nil)
}

// A false return allows legacy callers to undo the field they edited. Once
// another snapshot owns the draft, the HTTP error is final and callers must
// not write any of their previous field values into that newer snapshot.
func (h *Handler) persistConfigDraftLocked(c *gin.Context, rename *configPoolRename) bool {
	before := h.configSnapshot.Load()
	previousBody, previousExisted, errPreviousBody := h.readPersistedConfigBodyLocked()
	if errPreviousBody != nil {
		configReadFailure(c, errPreviousBody)
		return false
	}
	if !configSourceUnchanged(c, previousBody, previousExisted, before) {
		h.resetConfigDraftLocked()
		return false
	}
	candidate, errCandidate := config.Clone(h.cfg)
	if errCandidate != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to snapshot runtime configuration"})
		return false
	}
	// The checked snapshot is already a rollback baseline. Parse the old
	// stream separately only for unbound embedders or legacy inputs that
	// need to borrow management metadata, keeping those pointers private.
	previousCfg := before
	needsMetadata := false
	for _, ref := range candidate.APICredentialRefs() {
		if ref.Management.CredentialID == "" {
			needsMetadata = true
			break
		}
	}
	if previousCfg == nil || previousCfg.SourceETag == "" || needsMetadata {
		var errPreviousConfig error
		previousCfg, errPreviousConfig = config.ParseConfigSnapshot(previousBody)
		if errPreviousConfig != nil {
			configFailure(c, http.StatusInternalServerError, "read_failed", "Cannot load the current configuration.")
			return false
		}
		if needsMetadata {
			config.RetainAPIManagement(candidate, previousCfg)
		}
	}
	if _, errPrepare := synthesizer.PrepareManagedCredentials(candidate); errPrepare != nil {
		configFailure(c, http.StatusBadRequest, "invalid_config", "Cannot prepare configuration credentials.")
		return false
	}
	publishedCandidate, errPublishedCandidate := config.Clone(candidate)
	if errPublishedCandidate != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to snapshot published configuration"})
		return false
	}
	localCandidate, errLocalCandidate := config.Clone(candidate)
	if errLocalCandidate != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to snapshot editable configuration"})
		return false
	}
	// Preserve comments when writing.
	if !h.saveConfigDraftLocked(c, candidate, previousBody) {
		return false
	}
	savedTag := candidate.SourceETag
	publishedCandidate.SourceETag = savedTag
	localCandidate.SourceETag = savedTag

	// Release the handler lock before any runtime callback, including
	// proxy binding migration and compensation.
	save := configPublication{
		before: before, fallback: previousCfg, source: previousBody,
		published: publishedCandidate, editable: localCandidate, rename: rename,
	}
	h.mu.Unlock()
	result, ok := h.applyConfigSave(c, candidate, save)
	h.mu.Lock()
	if !ok {
		return h.configSnapshot.Load() != before
	}
	response := gin.H{"status": "ok", "applied": result.Applied}
	if savedTag != "" && strings.HasSuffix(c.FullPath(), "/routing/credentials") {
		response["config_etag"] = savedTag
	}
	if rawFields, exists := c.Get(managementResponseFieldsKey); exists {
		if fields, ok := rawFields.(gin.H); ok {
			for key, value := range fields {
				response[key] = value
			}
		}
	}
	if result.RestartRequired {
		response["restart_required"] = true
		response["restart_fields"] = result.RestartFields
	}
	c.JSON(http.StatusOK, response)
	return true
}

func (h *Handler) applyRuntimeConfig(ctx context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
	if h == nil || candidate == nil {
		return config.RuntimeApplyResult{}, errors.New("runtime configuration is unavailable")
	}
	h.mu.Lock()
	applier := h.runtimeConfigApplier
	proxyPoolManager := h.proxyPoolManager
	authManager := h.authManager
	mutationTasks := h.chatGPTWebMutationTasks
	h.mu.Unlock()
	if applier != nil {
		return applier(ctx, candidate)
	}
	if proxyPoolManager != nil {
		if errProxyConfig := proxyPoolManager.UpdateConfig(candidate); errProxyConfig != nil {
			return config.RuntimeApplyResult{}, errProxyConfig
		}
	}
	if authManager != nil {
		authManager.SetConfig(candidate)
	}
	if mutationTasks != nil {
		mutationTasks.updateWorkerLimit(candidate.ChatGPTWeb.Import.Resolved().Workers)
	}
	return config.RuntimeApplyResult{Applied: true}, nil
}

func (h *Handler) readPersistedConfigBodyLocked() ([]byte, bool, error) {
	if h == nil {
		return nil, false, nil
	}
	body, errRead := config.ReadConfigFile(h.configFilePath)
	if errRead == nil {
		return body, true, nil
	}
	if errors.Is(errRead, os.ErrNotExist) {
		return nil, false, nil
	}
	return nil, false, errRead
}

func (h *Handler) restorePersistedConfigFileLocked(previousBody []byte, previousExisted bool) error {
	if h == nil {
		return nil
	}
	// Legacy rollback callers must still own an identified draft. Never
	// turn the latest bytes on disk into an unconditional undo operation.
	if h.cfg == nil || h.cfg.SourceETag == "" {
		return config.ErrConfigSourceChanged
	}
	if !previousExisted {
		previousBody = nil
	}
	return h.restoreConfigSource(configPublication{source: previousBody, published: h.cfg})
}

// Helper methods for simple types
func (h *Handler) updateBoolField(c *gin.Context, set func(bool)) {
	var body struct {
		Value *bool `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	set(*body.Value)
	h.persistLocked(c)
}

func (h *Handler) updateIntField(c *gin.Context, set func(int)) {
	h.updateIntFieldNormalized(c, nil, set)
}

func (h *Handler) updateIntFieldNormalized(c *gin.Context, normalize func(int) int, set func(int)) {
	var body struct {
		Value *int `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	value := *body.Value
	if normalize != nil {
		value = normalize(value)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	set(value)
	h.persistLocked(c)
}

func (h *Handler) updateStringField(c *gin.Context, set func(string)) {
	var body struct {
		Value *string `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	set(*body.Value)
	h.persistLocked(c)
}

// SavedTrustedProxies returns the administrator's current settings, which
// can differ from the proxies installed when the listener was started.
func (h *Handler) SavedTrustedProxies() []string {
	if cfg := h.currentConfig(); cfg != nil {
		return slices.Clone(cfg.TrustedProxies)
	}
	return nil
}
