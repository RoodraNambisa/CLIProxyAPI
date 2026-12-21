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

// persistLocked saves the current in-memory config to disk.
// It expects the caller to hold h.settings.mu.
func (h *Handler) persistLocked(c *gin.Context) bool {
	if err := validateConfigDraft(h.settings.draft); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return false
	}
	return h.persistConfigDraftLocked(c, nil)
}

// A false return allows legacy callers to undo the field they edited. Once
// another snapshot owns the draft, the HTTP error is final and callers must
// not write any of their previous field values into that newer snapshot.
func (h *Handler) persistConfigDraftLocked(c *gin.Context, rename *configPoolRename) bool {
	candidate, err := config.Clone(h.settings.draft)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to snapshot runtime configuration"})
		return false
	}
	return h.commitConfigCandidateLocked(c, candidate, rename, nil)
}

// commitConfigCandidateLocked takes ownership of a validated private draft.
// prepared can derive response fields from the exact normalized configuration
// before saving. No candidate becomes visible until the runtime accepts it.
func (h *Handler) commitConfigCandidateLocked(c *gin.Context, candidate *config.Config, rename *configPoolRename, prepared func(*config.Config) bool) bool {
	before := h.settings.published.Load()
	previousBody, previousExisted, errPreviousBody := h.settings.readPersistedConfigBodyLocked()
	if errPreviousBody != nil {
		configReadFailure(c, errPreviousBody)
		return false
	}
	if !configSourceUnchanged(c, previousBody, previousExisted, before) {
		h.settings.resetConfigDraftLocked()
		return false
	}
	// Only this candidate owns the requested changes. The compatibility
	// editor's shared draft may still represent the previous generation.
	intent := config.CaptureCredentialEdits(before, candidate)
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
	if prepared != nil && !prepared(candidate) {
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
	if !h.settings.saveConfigDraftLocked(c, candidate, intent, previousBody) {
		return false
	}
	savedTag := candidate.SourceETag
	publishedCandidate.SourceETag = savedTag
	localCandidate.SourceETag = savedTag

	// Release the draft lock before any runtime callback, including
	// proxy binding migration and compensation.
	save := configPublication{
		before: before, fallback: previousCfg, source: previousBody,
		published: publishedCandidate, editable: localCandidate, rename: rename,
	}
	result, ok := func() (config.RuntimeApplyResult, bool) {
		h.settings.mu.Unlock()
		defer h.settings.mu.Lock()
		return h.applyConfigSave(c, candidate, save)
	}()
	if !ok {
		return h.settings.published.Load() != before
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

func (h *Handler) configApplier() configApplier {
	h.mu.Lock()
	applier := h.runtimeConfigApplier
	proxyPoolManager := h.proxyPoolManager
	authManager := h.authManager
	mutationTasks := h.tasks.ready().mutations
	h.mu.Unlock()
	if applier != nil {
		return applier
	}
	return func(ctx context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
		if candidate == nil {
			return config.RuntimeApplyResult{}, errors.New("runtime configuration is unavailable")
		}
		if proxyPoolManager != nil {
			if errProxyConfig := proxyPoolManager.UpdateConfig(candidate); errProxyConfig != nil {
				return config.RuntimeApplyResult{}, errProxyConfig
			}
		}
		if authManager != nil {
			authManager.ApplyServiceConfig(candidate, nil)
		}
		if mutationTasks != nil {
			mutationTasks.updateWorkerLimit(candidate.ChatGPTWeb.Import.Resolved().Workers)
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	}
}

func (store *configurationStore) readPersistedConfigBodyLocked() ([]byte, bool, error) {
	if store == nil {
		return nil, false, nil
	}
	body, errRead := config.ReadConfigFile(store.path)
	if errRead == nil {
		return body, true, nil
	}
	if errors.Is(errRead, os.ErrNotExist) {
		return nil, false, nil
	}
	return nil, false, errRead
}

func (store *configurationStore) restorePersistedConfigFileLocked(previousBody []byte, previousExisted bool) error {
	if store == nil {
		return nil
	}
	// Legacy rollback callers must still own an identified draft. Never
	// turn the latest bytes on disk into an unconditional undo operation.
	if store.draft == nil || store.draft.SourceETag == "" {
		return config.ErrConfigSourceChanged
	}
	if !previousExisted {
		previousBody = nil
	}
	return store.restoreConfigSource(configPublication{source: previousBody, published: store.draft})
}

// Decode before taking the lock. The setter only sees the draft belonging
// to this edit, never a pointer captured before another reload.
func writeScalar[T bool | int | string](h *Handler, c *gin.Context, set func(*config.Config, T)) {
	var body struct {
		Value *T `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.editDraft(c, func(draft *config.Config) string {
		set(draft, *body.Value)
		return ""
	})
}

// The write token serializes management edits. The draft lock also excludes
// SetConfig, including hot reloads initiated outside the HTTP middleware.
func (h *Handler) editDraft(c *gin.Context, edit func(*config.Config) string) {
	release, ok := h.beginConfigWrite(c)
	if !ok {
		return
	}
	defer release()
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if h.settings.draft == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	if missing := edit(h.settings.draft); missing != "" {
		c.JSON(http.StatusNotFound, gin.H{"error": missing})
		return
	}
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

func validateConfigDraft(cfg *config.Config) error {
	for _, check := range []func() error{
		cfg.ValidateMetaKeys, cfg.ValidateXAIKeys, cfg.ValidateNetwork,
		cfg.ValidateCredentialWeights, cfg.ValidateCredentialRequestRetries,
		cfg.ValidateRequestScopedErrorRules, cfg.ValidateModelContextLengths,
		cfg.ValidateModelThinking, cfg.ValidateModelInputModalities,
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}
