package thinking

import (
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// MayContainCodexUpdate is a fast negative check. Any ASCII byte in the type
// string may use a JSON Unicode escape. Callers still check decoded input items.
func MayContainCodexUpdate(body []byte) bool {
	return util.ContainsRequestToken(body, `"configuration_update"`) || util.ContainsRequestToken(body, `\u00`)
}

// Legacy compact requests switch effort appliers only for actual updates.
func hasConfigurationUpdates(body []byte) bool {
	if !MayContainCodexUpdate(body) {
		return false
	}
	input := gjson.Get(unsafe.String(unsafe.SliceData(body), len(body)), "input")
	found := false
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool {
			found = item.Get("type").Str == "configuration_update"
			return !found
		})
	}
	return found
}

// Normalize a timeline after route selection. Only top-level input items belong
// to this protocol. In particular, never change a tool's nested JSON arguments.
func normalizeCodexUpdates(body []byte, info *registry.ModelInfo, override bool) ([]byte, bool, error) {
	native := info != nil && info.SupportConfigurationUpdate && !override
	raw := unsafe.String(unsafe.SliceData(body), len(body))
	input := gjson.Get(raw, "input")
	if !input.IsArray() {
		return body, false, nil
	}
	var next []byte
	var last string
	var err error
	// Copy the unchanged prefix only on the first edit. gjson indices during
	// array iteration are relative to the original document.
	start := input.Index + 1
	count := 0
	input.ForEach(func(_, item gjson.Result) bool {
		output := item.Raw
		if item.Get("type").String() == "configuration_update" {
			effort := item.Get("reasoning.effort")
			if effort.Type == gjson.String && strings.TrimSpace(effort.Str) != "" {
				level := strings.ToLower(strings.TrimSpace(effort.Str))
				if native {
					if !IsUserDefinedModel(info) && info.Thinking != nil {
						_, err = ValidateConfig(ThinkingConfig{Mode: ModeLevel, Level: ThinkingLevel(level)}, info, "openai-response", "codex", false)
						if err != nil {
							return false
						}
					}
					if level != effort.Str {
						output, err = sjson.Set(item.Raw, "reasoning.effort", level)
					}
				} else {
					last = level
					// Deadline renewals on public Responses endpoints have independent semantics.
					if item.Get("reasoning.experimental.persistent").Exists() {
						output, err = sjson.Delete(item.Raw, "reasoning.effort")
					} else {
						output = ""
					}
				}
			}
		}
		if err != nil {
			return false
		}
		if next == nil && output == item.Raw {
			count++
			return true
		}
		if next == nil {
			next = make([]byte, 1, len(input.Raw))
			next[0] = '['
			if count > 0 {
				if item.Index < start || item.Index > len(raw) {
					err = NewThinkingError(ErrUnknownLevel, "invalid configuration update offset")
					return false
				}
				prefix := strings.TrimSpace(raw[start:item.Index])
				next = append(next, strings.TrimSuffix(prefix, ",")...)
			}
		}
		if output != "" {
			if count > 0 {
				next = append(next, ',')
			}
			next = append(next, output...)
			count++
		}
		return true
	})
	if err != nil || next == nil {
		return body, false, err
	}
	out, err := sjson.SetRawBytes(body, "input", append(next, ']'))
	if err == nil && last != "" && !override {
		out, err = sjson.SetBytes(out, "reasoning.effort", last)
	}
	if err != nil {
		return body, false, err
	}
	return out, true, nil
}

// Strip overridden timeline effort without disturbing other update types.
func StripOverriddenCodexEffort(body []byte) []byte {
	if !MayContainCodexUpdate(body) {
		return body
	}
	if out, _, err := normalizeCodexUpdates(body, nil, true); err == nil {
		return out
	}
	return body
}
