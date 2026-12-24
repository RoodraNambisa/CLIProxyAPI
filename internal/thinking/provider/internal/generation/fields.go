// Package generation edits the thinkingConfig object shared by direct and
// wrapped Google requests. Providers select the wire format and model limits.
package generation

import (
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Path names the settings object, not the surrounding conversation.
type Path string

const (
	Direct  Path = "generationConfig.thinkingConfig"
	Wrapped Path = "request.generationConfig.thinkingConfig"
)

// Prepare preserves unsupported modes and models without parsing their input.
func Prepare(body []byte, config thinking.ThinkingConfig, model *registry.ModelInfo) ([]byte, bool) {
	if !thinking.IsUserDefinedModel(model) && model.Thinking == nil {
		return body, false
	}
	switch config.Mode {
	case thinking.ModeLevel, thinking.ModeBudget, thinking.ModeAuto, thinking.ModeNone:
		if !gjson.ValidBytes(body) {
			body = []byte("{}")
		}
		return body, true
	default:
		return body, false
	}
}

// Level keeps visibility independent unless the level is fully disabled.
// An includeThoughts-only object could re-enable thinking on default-on models.
func (p Path) Level(body []byte, cfg thinking.ThinkingConfig) ([]byte, error) {
	if cfg.Mode == thinking.ModeNone && cfg.Budget == 0 && cfg.Level == "" {
		return sjson.DeleteBytes(body, string(p))
	}
	if cfg.Level == "" && cfg.Mode == thinking.ModeNone {
		return p.edit(body, "thinkingLevel", nil)
	}
	return p.edit(body, "thinkingLevel", string(cfg.Level))
}

func (p Path) Budget(body []byte, budget int) ([]byte, error) {
	return p.edit(body, "thinkingBudget", budget)
}

// OnlyVisibility removes an amount below the provider minimum. Explicit
// summary visibility still applies for models which can report it separately.
func (p Path) OnlyVisibility(body []byte) ([]byte, error) {
	result, err := sjson.DeleteBytes(body, string(p))
	if err != nil {
		return body, err
	}
	if v, ok := p.visibility(body); ok {
		return sjson.SetBytes(result, string(p)+".includeThoughts", v)
	}
	return result, nil
}

// Visibility follows the first explicit selector in the original request.
// Lookup by complete path preserves the established duplicate-key behavior.
func (p Path) visibility(body []byte) (bool, bool) {
	if !util.JSONMayContainAnyField(body, "includeThoughts", "include_thoughts") {
		return false, false
	}
	for _, key := range []string{".includeThoughts", ".include_thoughts"} {
		v := gjson.GetBytes(body, string(p)+key)
		if v.Type == gjson.True || v.Type == gjson.False {
			return v.Type == gjson.True, true
		}
	}
	return false, false
}

// Match SJSON's first parent even if a later duplicate contains the field.
// The read-only view never escapes this function. Do not copy the contents
// or the entire request envelope to obtain the small configuration object.
func (p Path) firstSettings(body []byte) string {
	raw := unsafe.String(unsafe.SliceData(body), len(body))
	if p == Wrapped {
		raw = gjson.Get(raw, "request").Raw
	}
	settings := gjson.Get(raw, "generationConfig").Get("thinkingConfig")
	return strings.Clone(settings.Raw)
}

// Strip aliases and conflicting fields in the small settings object. Replacing
// it once avoids materializing the entire input for each removed field.
func (p Path) edit(body []byte, key string, value any) ([]byte, error) {
	node := gjson.Parse(p.firstSettings(body))
	raw := node.Raw
	if node.IsObject() {
		for _, field := range []string{"thinkingBudget", "thinkingLevel", "thinking_budget", "thinking_level", "includeThoughts", "include_thoughts"} {
			if field != key && node.Get(field).Exists() {
				raw, _ = sjson.Delete(raw, field)
			}
		}
	}
	if value != nil {
		raw, _ = sjson.Set(raw, key, value)
	}
	if v, ok := p.visibility(body); ok {
		raw, _ = sjson.Set(raw, "includeThoughts", v)
	}
	if raw == node.Raw || raw == "" {
		return body, nil
	}
	// A missing field must be inserted in the first parent, not in another
	// matching parent located by the optimistic whole-path search.
	result, err := sjson.SetRawBytesOptions(body, string(p), []byte(raw), &sjson.Options{Optimistic: node.Exists()})
	if err != nil {
		// Keep non-object payloads intact for the protocol validator.
		return body, nil
	}
	return result, nil
}
