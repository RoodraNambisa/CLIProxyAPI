package management

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const configWriteVersionKey = "management_config_write_version"

// The version covers raw on-disk bytes, including comments, aliases and keys
// that are not represented by the runtime Config. Empty means no file.
func configETag(data []byte) string {
	return config.SourceETag(data)
}

// Embedders can construct a config without loading a file. Bind that initial
// copy at publication time. A loaded config already owns its source version.
func (h *Handler) bindConfigSource(snapshot *config.Config) {
	if snapshot != nil && snapshot.SourceETag == "" && h.configFilePath != "" {
		snapshot.SourceETag, _ = h.diskConfigETag()
	}
}

func (h *Handler) diskConfigETag() (string, error) {
	file, err := os.Open(h.configFilePath)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	hash := sha256.New()
	if _, err = io.Copy(hash, file); err != nil {
		return "", err
	}
	return `"` + hex.EncodeToString(hash.Sum(nil)) + `"`, nil
}

func (h *Handler) lockConfigRead(c *gin.Context) (func(), bool) {
	ctx := context.Background()
	if c.Request != nil {
		ctx = c.Request.Context()
	}
	unlock, err := h.configMutationMu.lock(ctx)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusRequestTimeout, gin.H{"error": "configuration read canceled"})
		return nil, false
	}
	return unlock, true
}

func setConfigETag(c *gin.Context, tag string) {
	if tag == "" {
		return
	}
	c.Header("ETag", tag)
	c.Writer.Header().Add("Access-Control-Expose-Headers", "ETag")
}

// Strong comparison only. A quoted comma is part of an opaque entity tag.
func configIfMatch(values []string, current string) bool {
	if len(values) == 0 {
		return true
	}
	if current == "" {
		return false
	}
	field := strings.TrimSpace(strings.Join(values, ","))
	if field == "*" {
		return true
	}
	quoted, start := false, 0
	for i := 0; i < len(field); i++ {
		switch field[i] {
		case '"':
			quoted = !quoted
		case ',':
			if !quoted {
				if strings.TrimSpace(field[start:i]) == current {
					return true
				}
				start = i + 1
			}
		}
	}
	return strings.TrimSpace(field[start:]) == current
}

func configWriteConflict(c *gin.Context, current string) {
	setConfigETag(c, current)
	if len(c.Request.Header.Values("If-Match")) != 0 {
		c.AbortWithStatusJSON(http.StatusPreconditionFailed, gin.H{"error": "precondition_failed"})
		return
	}
	c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "config_changed"})
}

// Check before any handler mutates its editable copy. Keep the existing
// transaction lock through runtime application and any rollback. Direct YAML
// users also enter this path when not mounted behind the middleware.
func (h *Handler) beginConfigWrite(c *gin.Context) (func(), bool) {
	if _, locked := c.Get(configWriteVersionKey); locked {
		return func() {}, true
	}
	unlock, err := h.configMutationMu.lock(c.Request.Context())
	if err != nil {
		c.AbortWithStatusJSON(http.StatusRequestTimeout, gin.H{"error": "configuration update canceled"})
		return nil, false
	}
	tag, err := h.diskConfigETag()
	if err != nil {
		unlock()
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "read_failed"})
		return nil, false
	}
	if !configIfMatch(c.Request.Header.Values("If-Match"), tag) {
		unlock()
		configWriteConflict(c, tag)
		return nil, false
	}
	c.Set(configWriteVersionKey, tag)
	return unlock, true
}

func configSourceUnchanged(c *gin.Context, body []byte, exists bool) bool {
	tag := ""
	if exists {
		tag = configETag(body)
	}
	if original, ok := c.Get(configWriteVersionKey); (ok && original != tag) || !configIfMatch(c.Request.Header.Values("If-Match"), tag) {
		configWriteConflict(c, tag)
		return false
	}
	return true
}

// Roll back only the editable copy after a failed precondition. Published
// snapshots and the runtime were never changed by this transaction.
func (h *Handler) resetConfigDraftLocked() {
	if previous := h.configSnapshot.Load(); previous != nil {
		if editable, err := config.Clone(previous); err == nil {
			*h.cfg = *editable
		}
	}
}

func (h *Handler) saveConfigDraftLocked(c *gin.Context, candidate *config.Config, source []byte) bool {
	if published := h.configSnapshot.Load(); published != nil && candidate.SourceETag == "" {
		candidate.SourceETag = published.SourceETag
	}
	err := config.SaveConfigPreserveCommentsFromSnapshot(h.configFilePath, candidate, source)
	if errors.Is(err, config.ErrConfigSourceChanged) {
		h.resetConfigDraftLocked()
		current, _ := h.diskConfigETag()
		configWriteConflict(c, current)
		return false
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to save config: " + err.Error()})
		return false
	}
	return true
}
