package management

import (
	"context"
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

func (h *Handler) configWriteSource(c *gin.Context, allowMissing bool) ([]byte, bool) {
	body, err := config.ReadConfigFile(h.configFilePath)
	if errors.Is(err, os.ErrNotExist) {
		if !configSourceUnchanged(c, nil, false) {
			return nil, false
		}
		if !allowMissing {
			configFailure(c, http.StatusNotFound, "not_found", "Configuration file not found.")
			return nil, false
		}
	} else if err != nil {
		configFailure(c, http.StatusInternalServerError, "read_failed", "Cannot read configuration.")
		return nil, false
	}
	return body, configSourceUnchanged(c, body, err == nil)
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
// Validation and application must never hold h.mu: the runtime can call SetConfig.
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
	if candidate == nil {
		return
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
	if err = config.WriteConfigFileFromSnapshot(h.configFilePath, source, body); err != nil {
		if errors.Is(err, config.ErrConfigSourceChanged) {
			current, _ := h.diskConfigETag()
			configWriteConflict(c, current)
		} else {
			configFailure(c, http.StatusInternalServerError, "write_failed", "Cannot save configuration.")
		}
		return
	}
	result, errApply := h.applyRuntimeConfig(ctx, candidate)
	if errApply != nil {
		h.rollbackConfigDocument(c, source, body, before)
		return
	}
	// An editor can replace the file while a successful runtime callback
	// runs. Keep the published snapshot paired with the version actually
	// applied, and report the newer disk version without rolling it back.
	current, errRead := h.diskConfigETag()
	h.mu.Lock()
	newer := h.newerConfigPublished(before, published.SourceETag)
	if !newer {
		h.cfg = editable
		h.configSnapshot.Store(published)
	}
	h.mu.Unlock()
	if errRead != nil {
		configFailure(c, http.StatusInternalServerError, "read_failed", "Cannot verify the stored configuration version.")
		return
	}
	if newer || current != published.SourceETag {
		configWriteConflict(c, current)
		return
	}
	setConfigETag(c, published.SourceETag)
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

// A watcher or an embedder can publish during the unlocked runtime callback.
// Only the previous version and this transaction's candidate belong to us.
func (h *Handler) newerConfigPublished(before *config.Config, savedTag string) bool {
	current := h.configSnapshot.Load()
	return current != nil && current != before && current.SourceETag != savedTag &&
		(before == nil || current.SourceETag != before.SourceETag)
}

func (h *Handler) rollbackConfigDocument(c *gin.Context, source, saved []byte, before *config.Config) {
	savedTag := configETag(saved)
	errFile := config.WriteConfigFileFromSnapshot(h.configFilePath, saved, source)
	var errRuntime error
	if !h.newerConfigPublished(before, savedTag) {
		var restored *config.Config
		restored, errRuntime = config.Clone(before)
		if errRuntime == nil && restored != nil {
			_, errRuntime = h.applyRuntimeConfig(context.WithoutCancel(c.Request.Context()), restored)
		}
		// Never let the mutable draft share the callback's runtime pointer.
		h.mu.Lock()
		if !h.newerConfigPublished(before, savedTag) {
			h.configSnapshot.Store(before)
			if before == nil {
				h.cfg = nil
			} else if draft, errClone := config.Clone(before); errClone != nil {
				errRuntime = errors.Join(errRuntime, errClone)
			} else {
				h.cfg = draft
			}
		}
		h.mu.Unlock()
	}
	if errFile != nil || errRuntime != nil {
		configFailure(c, http.StatusInternalServerError, "rollback_failed", "Runtime update failed and rollback was incomplete.")
		return
	}
	configFailure(c, http.StatusInternalServerError, "runtime_update_failed", "Runtime update failed. The previous configuration was restored.")
}
