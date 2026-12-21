package management

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"gopkg.in/yaml.v3"
)

var (
	errProtectedField = errors.New("protected configuration field")
	errUnknownField   = errors.New("unknown configuration field")
	errFieldValue     = errors.New("invalid configuration value")
)

// ConfigField is mounted behind the same availability and authentication
// middleware as GetConfig. Mount PATCH /config here as well as /config/*path.
func (h *Handler) ConfigField(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	if h == nil || h.settings.path == "" {
		configFailure(c, http.StatusServiceUnavailable, "config_unavailable", "Configuration is unavailable.")
		return
	}
	method := c.Request.Method
	switch method {
	case http.MethodGet, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		configFailure(c, http.StatusMethodNotAllowed, "method_not_allowed", "Unsupported configuration operation.")
		return
	}
	path, err := configFieldPath(c)
	if err != nil {
		configFieldError(c, err)
		return
	}
	if method == http.MethodGet {
		field, errField := h.resolveConfigField(path)
		if errField != nil {
			configFieldError(c, errField)
			return
		}
		h.settings.getConfigField(c, path, field)
		return
	}
	// DELETE is not in the legacy middleware's list. beginConfigWrite also
	// handles direct calls and reuses the middleware's lock for PUT/PATCH.
	unlock, ok := h.beginConfigWrite(c)
	if !ok {
		return
	}
	defer unlock()
	var body []byte
	if method != http.MethodDelete {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxConfigFieldBody)
		body, ok = readConfigBody(c)
		if !ok {
			return
		}
	}
	h.UpdateConfigField(c, path, body, method == http.MethodPatch)
}

const maxConfigFieldBody = 16 << 20

// UpdateConfigField lets authenticated management routes submit a local edit
// after decoding their own request shape. It owns the write lock and response.
// Pass nil to delete, a bare JSON value to replace, or merge=true to patch.
// Do not call while holding h.settings.mu.
func (h *Handler) UpdateConfigField(c *gin.Context, path []string, body json.RawMessage, merge bool) {
	c.Header("Cache-Control", "no-store")
	if h == nil || h.settings.path == "" {
		configFailure(c, http.StatusServiceUnavailable, "config_unavailable", "Configuration is unavailable.")
		return
	}
	if len(path) == 0 && (!merge || body == nil) {
		configFieldError(c, config.ErrConfigFieldPath)
		return
	}
	if len(body) > maxConfigFieldBody {
		configFailure(c, http.StatusRequestEntityTooLarge, "body_too_large", "Configuration request exceeds the size limit.")
		return
	}
	field, err := h.resolveConfigField(path)
	if err != nil {
		configFieldError(c, err)
		return
	}
	unlock, ok := h.beginConfigWrite(c)
	if !ok {
		return
	}
	defer unlock()
	var update *yaml.Node
	if body != nil {
		update, err = decodeConfigJSON(body)
		if err != nil {
			configFailure(c, http.StatusBadRequest, "invalid_json", "Expected one JSON value without duplicate keys.")
			return
		}
		if len(path) == 0 && update.Kind != yaml.MappingNode {
			configFailure(c, http.StatusBadRequest, "config_must_be_object", "A root patch requires a JSON object.")
			return
		}
	}
	source, ok := h.settings.configWriteSource(c, false)
	if !ok {
		return
	}
	doc, err := config.DecodeFirstConfigDocument(source)
	if err != nil {
		invalidConfig(c)
		return
	}
	if err = field.validate(doc, update, merge); err != nil {
		configFieldError(c, err)
		return
	}
	updated, err := config.UpdateConfigYAML(source, path, update, merge)
	if err != nil {
		if errors.Is(err, config.ErrConfigFieldNotFound) {
			setConfigETag(c, configETag(source))
		}
		configFieldError(c, err)
		return
	}
	h.commitConfigDocument(c, source, updated, false)
}

func configFieldPath(c *gin.Context) ([]string, error) {
	raw := c.Param("path")
	if raw == "" && c.Request.Method == http.MethodPatch && strings.HasSuffix(c.Request.URL.Path, "/config") {
		return nil, nil
	}
	// Gin normally matches the decoded URL. An escaped slash must never add
	// a level to the path or change the authorization decision.
	if !strings.HasPrefix(raw, "/") || len(raw) > 4096 || strings.Contains(strings.ToLower(c.Request.URL.EscapedPath()), "%2f") {
		return nil, config.ErrConfigFieldPath
	}
	return strings.Split(raw[1:], "/"), nil
}

func (h *Handler) resolveConfigField(parts []string) (configFieldSpec, error) {
	field := configFieldSpec{typ: reflect.TypeFor[config.Config](), solverOnly: h.sentinelOnly}
	if len(parts) > 64 {
		return field, config.ErrConfigFieldPath
	}
	for _, part := range parts {
		if !validConfigKey(part) || strings.ContainsAny(part, "%\\/?#[]") || strings.IndexFunc(part, unicode.IsSpace) >= 0 {
			return field, config.ErrConfigFieldPath
		}
		var err error
		field, err = field.child(part)
		if err != nil {
			return field, err
		}
	}
	return field, nil
}

func validConfigKey(key string) bool {
	return key != "" && key != "." && key != ".." && key != "<<" && len(key) <= 512 &&
		utf8.ValidString(key) && strings.TrimSpace(key) == key && strings.IndexFunc(key, unicode.IsControl) < 0
}

func (store *configurationStore) getConfigField(c *gin.Context, path []string, field configFieldSpec) {
	unlock, ok := store.lockConfigRead(c)
	if !ok {
		return
	}
	data, err := config.ReadConfigFile(store.path)
	unlock()
	if errors.Is(err, os.ErrNotExist) {
		configFieldError(c, config.ErrConfigFieldNotFound)
		return
	}
	if err != nil {
		configReadFailure(c, err)
		return
	}
	setConfigETag(c, configETag(data))
	doc, err := config.DecodeFirstConfigDocument(data)
	if err != nil {
		invalidConfig(c)
		return
	}
	redactSharedConfigSecrets(doc)
	node, err := config.ConfigYAMLValue(doc, path)
	if err != nil {
		configFieldError(c, err)
		return
	}
	value, err := field.project(node)
	if err != nil {
		invalidConfig(c)
		return
	}
	response, err := json.Marshal(gin.H{"path": strings.Join(path, "/"), "value": value})
	if err != nil {
		invalidConfig(c)
		return
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", response)
}

func configFieldError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, config.ErrConfigFieldPath):
		configFailure(c, http.StatusBadRequest, "invalid_path", "Expected a path of mapping keys.")
	case errors.Is(err, errProtectedField):
		configFailure(c, http.StatusForbidden, "forbidden_field", "This field is unavailable through the configuration field API.")
	case errors.Is(err, errUnknownField), errors.Is(err, config.ErrConfigFieldNotFound):
		configFailure(c, http.StatusNotFound, "not_found", "Configuration field not found.")
	default:
		invalidConfig(c)
	}
}
