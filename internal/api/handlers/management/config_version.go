package management

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// configurationStore owns the editable draft, published snapshot and file
// identity. The transaction spans I/O and runtime apply. The draft mutex
// must be released around callbacks, which may publish a new configuration.
// Runtime services have a separate lock. Never acquire this mutex while
// holding the service lock.
type configurationStore struct {
	mu        sync.Mutex
	draft     *config.Config
	published atomic.Pointer[config.Config]
	path      string
	reload    sync.Mutex
	edits     managementContextMutex
	epoch     atomic.Uint64
}

const configWriteVersionKey = "management_config_write_version"

// The marker is scoped to the owning configuration store and live Gin request. A context
// copy or a later operation must never inherit a released write lock.
type configWriteToken struct {
	store   *configurationStore
	request *gin.Context
	tag     string
}

func configWriteOwner(c *gin.Context) *configWriteToken {
	marker, _ := c.Get(configWriteVersionKey)
	token, _ := marker.(*configWriteToken)
	if token == nil || token.request != c {
		return nil
	}
	return token
}

// The version covers raw on-disk bytes, including comments, aliases and keys
// that are not represented by the runtime Config. Empty means no file.
func configETag(data []byte) string {
	return config.SourceETag(data)
}

// Embedders can construct a config without loading a file. Bind that initial
// copy at publication time. A loaded config already owns its source version.
func (store *configurationStore) bindConfigSource(snapshot *config.Config) {
	if snapshot != nil && snapshot.SourceETag == "" && store.path != "" {
		snapshot.SourceETag, _ = store.diskConfigETag()
	}
}

func (store *configurationStore) diskConfigETag() (string, error) {
	tag, err := config.FileSourceETag(store.path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return tag, nil
}

func (store *configurationStore) lockConfigRead(c *gin.Context) (func(), bool) {
	if owner := configWriteOwner(c); owner != nil && owner.store == store {
		return func() {}, true
	}
	ctx := context.Background()
	if c.Request != nil {
		ctx = c.Request.Context()
	}
	unlock, err := store.edits.lock(ctx)
	if err != nil {
		configFailure(c, http.StatusRequestTimeout, "read_canceled", "Configuration read canceled.")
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
	matched := false
	for {
		tag := field
		field = strings.TrimPrefix(field, "W/")
		if len(field) == 0 || field[0] != '"' {
			return false
		}
		end := strings.IndexByte(field[1:], '"')
		if end < 0 {
			return false
		}
		end += 2
		for i := 1; i < end-1; i++ {
			if field[i] < 0x21 || field[i] == 0x7f {
				return false
			}
		}
		matched = matched || tag[0] == '"' && field[:end] == current
		field = strings.TrimLeft(field[end:], " \t")
		if field == "" {
			return matched
		}
		if field[0] != ',' {
			return false
		}
		field = strings.TrimLeft(field[1:], " \t")
	}
}

func configReadFailure(c *gin.Context, err error) {
	switch {
	case errors.Is(err, config.ErrConfigFileBusy):
		configBusy(c)
	case errors.Is(err, config.ErrConfigSourceChanged):
		configWriteConflict(c, "")
	default:
		configFailure(c, http.StatusInternalServerError, "read_failed", "Cannot read configuration.")
	}
}

func configBusy(c *gin.Context) {
	configFailure(c, http.StatusServiceUnavailable, "config_busy", "Configuration is busy. Read it again before retrying.")
}

func configWriteConflict(c *gin.Context, current string) {
	setConfigETag(c, current)
	if len(c.Request.Header.Values("If-Match")) != 0 {
		configFailure(c, http.StatusPreconditionFailed, "precondition_failed", "Read the current configuration before retrying.")
		return
	}
	configFailure(c, http.StatusConflict, "config_changed", "Configuration changed during the update. Read it again.")
}

// configWriteEpoch is odd from draft editing through publication or rollback.
// Readers that cannot hold the mutation lock must check the same even epoch
// before and after constructing their result, including cache hits.
func (store *configurationStore) configWriteEpoch() uint64 {
	if store == nil {
		return 0
	}
	return store.epoch.Load()
}

func (store *configurationStore) configWriteInProgress() bool {
	return store.configWriteEpoch()&1 != 0
}

// Check before any handler mutates its editable copy. Keep the existing
// transaction lock through runtime application and any rollback. Direct YAML
// users also enter this path when not mounted behind the middleware.
func (h *Handler) beginConfigWrite(c *gin.Context) (func(), bool) {
	if owner := configWriteOwner(c); owner != nil && owner.store == &h.settings {
		return func() {}, true
	}
	unlock, err := h.settings.edits.lock(c.Request.Context())
	if err != nil {
		configFailure(c, http.StatusRequestTimeout, "update_canceled", "Configuration update canceled.")
		return nil, false
	}
	tag, err := h.settings.diskConfigETag()
	if err != nil {
		unlock()
		configReadFailure(c, err)
		return nil, false
	}
	if !configIfMatch(c.Request.Header.Values("If-Match"), tag) {
		unlock()
		configWriteConflict(c, tag)
		return nil, false
	}
	h.settings.epoch.Add(1)
	c.Set(configWriteVersionKey, &configWriteToken{store: &h.settings, request: c, tag: tag})
	return func() {
		defer unlock()
		defer h.settings.epoch.Add(1)
		defer c.Set(configWriteVersionKey, nil)
		// Legacy handlers edit the private draft before persistLocked reads
		// and parses the source. Discard failed edits even when that read
		// fails before reaching saveConfigDraftLocked.
		if c.Writer.Status() >= http.StatusBadRequest {
			h.settings.mu.Lock()
			defer h.settings.mu.Unlock()
			h.settings.resetConfigDraftLocked()
		}
	}, true
}

func configSourceUnchanged(c *gin.Context, body []byte, exists bool, baseline *config.Config) bool {
	tag := ""
	if exists {
		tag = configETag(body)
	}
	// A typed draft is based on the published snapshot. Raw edits are
	// instead based directly on the bytes read from disk.
	stale := baseline != nil && baseline.SourceETag != "" && baseline.SourceETag != tag
	if owner := configWriteOwner(c); stale || (owner != nil && owner.tag != tag) || !configIfMatch(c.Request.Header.Values("If-Match"), tag) {
		configWriteConflict(c, tag)
		return false
	}
	return true
}

// Roll back only the editable copy after a failed precondition. Published
// snapshots and the runtime were never changed by this transaction.
func (store *configurationStore) resetConfigDraftLocked() {
	if previous := store.published.Load(); previous != nil {
		if editable, err := config.Clone(previous); err == nil {
			if store.draft == nil {
				store.draft = editable
			} else {
				*store.draft = *editable
			}
		}
	}
}

func (store *configurationStore) saveConfigDraftLocked(c *gin.Context, candidate *config.Config, intent config.CredentialEditIntent, source []byte) bool {
	published := store.published.Load()
	if published != nil && candidate.SourceETag == "" {
		candidate.SourceETag = published.SourceETag
	}
	if published != nil && published.SourceETag == "" {
		published = nil
	}
	err := config.SavePreparedConfigChangesFromSnapshot(store.path, candidate, published, intent, source)
	if errors.Is(err, config.ErrConfigSourceChanged) {
		store.resetConfigDraftLocked()
		current, _ := store.diskConfigETag()
		configWriteConflict(c, current)
		return false
	}
	if err != nil {
		store.resetConfigDraftLocked()
		switch {
		case errors.Is(err, config.ErrInactiveCredentialChange):
			configFailure(c, http.StatusBadRequest, "inactive_credential_conflict", "This edit could activate a hidden credential. Review inactive or duplicate entries in the YAML configuration.")
		case errors.Is(err, config.ErrInvalidRenderedConfig):
			// An accepted typed edit produced an invalid serialization.
			// Keep the legacy server-error contract without writing it.
			configFailure(c, http.StatusInternalServerError, "invalid_rendered_config", "Cannot save the rendered configuration.")
		case errors.Is(err, config.ErrConfigFileBusy):
			configBusy(c)
		default:
			configFailure(c, http.StatusInternalServerError, "write_failed", "Cannot save configuration.")
		}
		return false
	}
	return true
}
