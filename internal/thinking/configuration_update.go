package thinking

import (
	"slices"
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

// CodexEffort gives a validated request baseline and an ordered update the
// same wire spelling. Persistent's "disabled" is a level, distinct from none.
func CodexEffort(config ThinkingConfig, support *registry.ThinkingSupport) string {
	if support == nil {
		return ""
	}
	switch config.Mode {
	case ModeLevel:
		return string(config.Level)
	case ModeAuto:
		if support.DynamicAllowed {
			return string(LevelAuto)
		}
	case ModeNone:
		if config.Budget == 0 && (support.ZeroAllowed || HasLevel(support.Levels, string(LevelNone))) {
			return string(LevelNone)
		}
		if config.Level != "" {
			return string(config.Level)
		}
		if len(support.Levels) > 0 {
			return support.Levels[0]
		}
	}
	return ""
}

type codexUpdateResult struct {
	found         bool
	useBodyEffort bool
}

func codexUpdateEffort(level string, info *registry.ModelInfo, mapMaximum bool) (string, error) {
	if IsUserDefinedModel(info) || info.Thinking == nil {
		return level, nil
	}
	config := ThinkingConfig{Mode: ModeLevel, Level: ThinkingLevel(level)}
	if mapMaximum {
		config.Level = configuredThinkingHighIntent(config.Level, info.Thinking)
	}
	validated, err := ValidateConfig(config, info, "openai-response", "codex", false)
	if err != nil {
		return "", err
	}
	if wire := CodexEffort(*validated, info.Thinking); wire != "" {
		return wire, nil
	}
	return level, nil
}

// Normalize a timeline after route selection. Only top-level input items belong
// to this protocol. In particular, never change a tool's nested JSON arguments.
func normalizeCodexUpdates(body []byte, info *registry.ModelInfo, override, mapMaximum bool) ([]byte, codexUpdateResult, error) {
	var result codexUpdateResult
	native := info != nil && info.SupportConfigurationUpdate && !override
	raw := unsafe.String(unsafe.SliceData(body), len(body))
	input := gjson.Get(raw, "input")
	if !input.IsArray() || !strings.HasSuffix(input.Raw, "]") {
		return body, result, nil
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
		if item.Get("type").Str == "configuration_update" {
			result.found = true
			reasoning := item.Get("reasoning")
			// A public renewal supersedes earlier effort choices, including a
			// stale source baseline. A new explicit effort still wins below.
			if !native && !override && reasoning.Get("experimental.persistent.deadline").Str == "24h" {
				last = ""
				result.useBodyEffort = true
			}
			effort := reasoning.Get("effort")
			if value := strings.TrimSpace(effort.Str); effort.Type == gjson.String && value != "" {
				level := strings.ToLower(value)
				if native {
					level, err = codexUpdateEffort(level, info, mapMaximum)
					if err == nil && level != effort.Str {
						output, err = sjson.Set(item.Raw, "reasoning.effort", level)
					}
				} else {
					last = level
					// Deadline renewals on public Responses endpoints have independent semantics.
					if reasoning.Get("experimental.persistent").Exists() {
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
			next = make([]byte, 0, len(body))
			next = append(next, raw[:start]...)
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
		return body, result, err
	}
	// The original array offsets delimit the replacement. Avoid asking SJSON
	// to locate and copy the entire input array a second time.
	inputEnd := len(next) + 1
	out := append(next, raw[input.Index+len(input.Raw)-1:]...)
	if last != "" && !override {
		out, err = foldCodexEffort(out, inputEnd, last)
		result.useBodyEffort = true
	}
	if err != nil {
		return body, result, err
	}
	return out, result, nil
}

// body is the private copy containing the reduced timeline. Edit just the
// reasoning object and reuse the space freed by removing the effort updates.
func foldCodexEffort(body []byte, inputEnd int, level string) ([]byte, error) {
	reasoning := gjson.Get(unsafe.String(unsafe.SliceData(body), len(body)), "reasoning")
	if reasoning.Exists() && !reasoning.IsObject() {
		return sjson.SetBytes(body, "reasoning.effort", level)
	}
	// A public deadline selects persistent reasoning without a fixed effort.
	// A replayed effort from an earlier turn must not introduce one.
	effort := reasoning.Get("effort")
	if !effort.Exists() && reasoning.Get("experimental.persistent.deadline").Str != "" {
		return body, nil
	}
	if effort.Raw == `"`+level+`"` {
		return body, nil
	}
	updated, err := sjson.Set(reasoning.Raw, "effort", level)
	if err != nil {
		return body, err
	}
	if !reasoning.Exists() {
		return slices.Insert(body, inputEnd, []byte(`,"reasoning":`+updated)...), nil
	}
	return slices.Replace(body, reasoning.Index, reasoning.Index+len(reasoning.Raw), []byte(updated)...), nil
}

// Strip overridden timeline effort without disturbing other update types.
func StripOverriddenCodexEffort(body []byte) []byte {
	if !MayContainCodexUpdate(body) {
		return body
	}
	if out, _, err := normalizeCodexUpdates(body, nil, true, false); err == nil {
		return out
	}
	return body
}
