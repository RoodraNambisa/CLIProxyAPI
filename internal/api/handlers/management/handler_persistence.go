package management

import (
	"errors"
	"net/http"
	"os"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
)

type configSaveOptions struct {
	rename   *configPoolRename
	prepared func(*config.Config) bool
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
		return false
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

// Use the same version check with or without the management middleware.
// A rejected edit never touches the editable or published configuration.
func (h *Handler) changeSetting(c *gin.Context, edit func(*config.Config) bool) bool {
	return h.editConfig(c, func(cfg *config.Config, _ *configSaveOptions) bool { return edit(cfg) })
}

func (h *Handler) editConfig(c *gin.Context, edit func(*config.Config, *configSaveOptions) bool) bool {
	release, ok := h.beginConfigWrite(c)
	if !ok {
		return false
	}
	defer release()
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	source := h.settings.published.Load()
	if source == nil {
		source = h.settings.draft
	}
	if source == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return false
	}
	candidate, err := config.Clone(source)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to snapshot runtime configuration"})
		return false
	}
	var opts configSaveOptions
	if !edit(candidate, &opts) {
		return false
	}
	if !h.acceptServiceSettings(c, candidate) {
		return false
	}
	if err := validateConfigDraft(candidate); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return false
	}
	return h.commitConfigCandidateLocked(c, candidate, opts.rename, opts.prepared)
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

// Reject incompatible settings before persisting either a typed edit or YAML.
func (h *Handler) acceptServiceSettings(c *gin.Context, candidate *config.Config) bool {
	if h.isolated && candidate.ValidateServiceUpdate(true) != nil {
		invalidConfig(c)
		return false
	}
	return true
}
