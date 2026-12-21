package management

import (
	"errors"
	"io"
	"net/http"
	"os"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	"golang.org/x/net/http/httpguts"
	"gopkg.in/yaml.v3"
)

// Only constant, non-sensitive diagnostics cross the HTTP boundary. YAML,
// credential and runtime errors may contain the complete submitted value.
func configFailure(c *gin.Context, status int, code, message string) {
	c.Header("Cache-Control", "no-store")
	retryable := status == http.StatusRequestTimeout || status == http.StatusServiceUnavailable
	c.AbortWithStatusJSON(status, managementRequestError(code, code, message, retryable))
}

func readConfigBody(c *gin.Context) ([]byte, bool) {
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			configFailure(c, http.StatusRequestEntityTooLarge, "body_too_large", "Configuration request exceeds the size limit.")
		} else {
			configFailure(c, http.StatusBadRequest, "invalid_body", "Cannot read configuration request.")
		}
		return nil, false
	}
	return body, true
}

func (store *configurationStore) configWriteSource(c *gin.Context, allowMissing bool) ([]byte, bool) {
	body, err := config.ReadConfigFile(store.path)
	if errors.Is(err, os.ErrNotExist) {
		if !configSourceUnchanged(c, nil, false, nil) {
			return nil, false
		}
		if !allowMissing {
			configFailure(c, http.StatusNotFound, "not_found", "Configuration file not found.")
			return nil, false
		}
	} else if err != nil {
		configReadFailure(c, err)
		return nil, false
	}
	return body, configSourceUnchanged(c, body, err == nil, nil)
}

func invalidConfig(c *gin.Context) {
	configFailure(c, http.StatusUnprocessableEntity, "invalid_config", "Configuration failed validation.")
}

// Validate untrimmed headers before any sanitization. Never write plaintext
// management keys, even temporarily, while preparing a complete replacement.
func (h *Handler) prepareConfigDocument(c *gin.Context, body []byte, previous *config.Config) ([]byte, *config.Config) {
	doc, err := config.DecodeFirstConfigDocument(body)
	if err != nil {
		configFailure(c, http.StatusBadRequest, "invalid_yaml", "Expected a valid YAML stream with a mapping in the first document.")
		return nil, nil
	}
	var raw config.Config
	if err = doc.Decode(&raw); err != nil || !httpguts.ValidHeaderFieldValue(raw.CodexHeaderDefaults.UserAgent) {
		invalidConfig(c)
		return nil, nil
	}
	for _, entry := range raw.CodexKey {
		if validateUserAgentHeader(entry.Headers) != nil {
			invalidConfig(c)
			return nil, nil
		}
	}
	candidate, err := config.ParseConfigBytes(body)
	if err != nil || h.sentinelOnly && !candidate.SentinelSolver.Enabled {
		invalidConfig(c)
		return nil, nil
	}
	changed := false
	if !h.sentinelOnly {
		changed, err = synthesizer.PrepareManagedCredentialsWithPrevious(candidate, previous)
		if err != nil {
			invalidConfig(c)
			return nil, nil
		}
		if changed {
			body, err = config.RenderManagedCredentialsYAML(body, candidate)
			if err != nil {
				invalidConfig(c)
				return nil, nil
			}
		}
	}
	if key := candidate.RemoteManagement.SecretKey; key != raw.RemoteManagement.SecretKey {
		body, err = config.UpdateConfigYAML(body, []string{"remote-management", "secret-key"}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, false)
		if err != nil {
			invalidConfig(c)
			return nil, nil
		}
		changed = true
	}
	if changed {
		count := len(candidate.APICredentialRefs())
		// Publish exactly the bytes that will be committed, including generated
		// metadata and the hash. A second load must never mutate the file.
		candidate, err = config.ParseConfigBytes(body)
		if err != nil || len(candidate.APICredentialRefs()) != count {
			invalidConfig(c)
			return nil, nil
		}
	}
	return body, candidate
}

// Both YAML uploads and field edits enter with the request's mutation lock.
// Validation and application must never hold h.settings.mu: the runtime can call SetConfig.
func (h *Handler) commitConfigDocument(c *gin.Context, source, body []byte, upload bool) {
	before := h.currentConfig()
	previous := before
	if source != nil && (previous == nil || previous.SourceETag != configETag(source)) {
		// A full upload can repair a broken on-disk version. Roll back to the
		// last published runtime even when it differs from the file.
		if disk, err := config.ParseConfigBytes(source); err == nil {
			previous = disk
		}
	}
	body, candidate := h.prepareConfigDocument(c, body, previous)
	if candidate == nil || !h.acceptServiceSettings(c, candidate) {
		return
	}
	// Startup may expand "~" or redirect auth files into a store mirror.
	// Field edits cannot change auth-dir. Keep the published directory
	// even when an external edit has advanced the source ahead of the
	// watcher. Compare raw settings on uploads to detect real changes.
	if before != nil {
		var stored struct {
			AuthDir string `yaml:"auth-dir"`
		}
		if !upload || source != nil && yaml.Unmarshal(source, &stored) == nil && stored.AuthDir == candidate.AuthDir {
			candidate.AuthDir = before.AuthDir
		}
	}
	published, err := config.Clone(candidate)
	if err != nil {
		configFailure(c, http.StatusInternalServerError, "snapshot_failed", "Cannot snapshot configuration.")
		return
	}
	editable, err := config.Clone(candidate)
	if err != nil {
		configFailure(c, http.StatusInternalServerError, "snapshot_failed", "Cannot snapshot configuration.")
		return
	}
	ctx := c.Request.Context()
	if ctx.Err() != nil {
		configFailure(c, http.StatusRequestTimeout, "update_canceled", "Configuration update canceled.")
		return
	}
	if h.settings.published.Load() != before {
		current, _ := h.settings.diskConfigETag()
		configWriteConflict(c, current)
		return
	}
	if err = config.WriteConfigFileFromSnapshot(h.settings.path, source, body); err != nil {
		if errors.Is(err, config.ErrConfigFileBusy) {
			configBusy(c)
		} else if errors.Is(err, config.ErrConfigSourceChanged) {
			current, _ := h.settings.diskConfigETag()
			configWriteConflict(c, current)
		} else {
			configFailure(c, http.StatusInternalServerError, "write_failed", "Cannot save configuration.")
		}
		return
	}
	result, ok := h.applyConfigSave(c, candidate, configPublication{
		before: before, source: source, saved: body, published: published, editable: editable,
	})
	if !ok {
		return
	}
	response := gin.H{"status": "ok", "applied": result.Applied}
	if upload {
		response["ok"] = true
		response["changed"] = []string{"config"}
	}
	if result.RestartRequired {
		response["restart_required"] = true
		response["restart_fields"] = result.RestartFields
	}
	c.JSON(http.StatusOK, response)
}

// Keep HTTP status, headers and diagnostics outside the file/runtime transaction.
func (h *Handler) applyConfigSave(c *gin.Context, candidate *config.Config, save configPublication) (config.RuntimeApplyResult, bool) {
	tx := configTransaction{store: &h.settings, apply: h.configApplier(), publish: h.publishCaptureAwareConfig}
	outcome := tx.run(c.Request.Context(), candidate, save)
	if outcome.tag != "" {
		setConfigETag(c, outcome.tag)
	}
	switch {
	case outcome.err == nil:
		return outcome.result, true
	case errors.Is(outcome.err, config.ErrConfigSourceChanged):
		configWriteConflict(c, outcome.tag)
	case errors.Is(outcome.err, errConfigCompensation):
		configFailure(c, http.StatusInternalServerError, "rollback_failed", "Runtime update failed. Check the current configuration before retrying.")
	case errors.Is(outcome.err, errConfigRestored):
		configFailure(c, http.StatusInternalServerError, "runtime_update_failed", "Runtime update failed. The previous file was restored.")
	default:
		configReadFailure(c, outcome.err)
	}
	return outcome.result, false
}
