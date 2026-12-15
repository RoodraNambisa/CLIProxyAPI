package openai

import (
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func codexClientNativeRoute(id string, providers codexClientModelProvidersFunc) bool {
	if providers == nil {
		return true
	}
	ps := providers(id)
	return len(ps) == 1 && strings.EqualFold(strings.TrimSpace(ps[0]), "codex")
}

func applyCodexClientWorkModes(entry map[string]any, info *registry.ModelInfo, native, named bool) {
	if !native {
		entry["use_responses_lite"] = false
	}
	entry["supports_reasoning_effort_updates"] = native && info != nil && info.SupportConfigurationUpdate
	if named && info != nil {
		applyCodexTemplateDeclarations(entry, info)
	}
	if !named || !native {
		filterCodexLegacyTools(entry)
		filterCodexAudio(entry)
	}
	var ultra, persistent bool
	if info != nil && info.Thinking != nil {
		ultra = (native && slices.Contains(info.Thinking.Modes, "ultra")) || slices.Contains(info.Thinking.Levels, "ultra")
		persistent = native && info.SupportsCodexPersistent()
	}
	// Persistent is a declared route capability. The client has built-in
	// guidance, accepts an explicit empty override and makes the budget optional.
	raw, ok := entry["supported_reasoning_levels"].([]any)
	if !ok {
		removePersistentInstructions(entry)
		return
	}
	levels := raw[:0]
	haveUltra, havePersistent := false, false
	agentEffort := stringModelValue(entry, "multi_agent_reasoning_effort")
	agentSupported, fallback := false, ""
	for _, v := range raw {
		item, _ := v.(map[string]any)
		effort := stringModelValue(item, "effort")
		switch effort {
		case "persistent":
			if !persistent || havePersistent {
				continue
			}
			havePersistent = true
		case "ultra":
			if !ultra || haveUltra {
				continue
			}
			haveUltra = true
		default:
			agentSupported = agentSupported || effort == agentEffort
			if fallback != "max" {
				fallback = effort
			}
		}
		levels = append(levels, v)
	}
	if fallback != "" {
		if ultra && !haveUltra {
			levels = append(levels, map[string]any{"effort": "ultra", "description": codexClientReasoningDescription("ultra")})
		}
		if persistent && !havePersistent {
			levels = append(levels, map[string]any{"effort": "persistent", "description": codexClientReasoningDescription("persistent")})
		}
		// Codex resolves Ultra to its override, Max, or the last non-Ultra
		// option. A trailing Persistent is a picker mode, not a wire effort.
		if ultra && persistent && !agentSupported {
			entry["multi_agent_reasoning_effort"] = fallback
		}
	}
	entry["supported_reasoning_levels"] = levels
	if !persistent || fallback == "" {
		removePersistentInstructions(entry)
	}
}

// Keep the template's descriptions and default when they agree with the
// registered route. Explicit discrete levels override template suggestions.
func applyCodexTemplateDeclarations(entry map[string]any, info *registry.ModelInfo) {
	if inputs, ok := entry["input_modalities"].([]any); ok && len(info.SupportedInputModalities) > 0 {
		entry["input_modalities"] = slices.DeleteFunc(inputs, func(value any) bool {
			modality, _ := value.(string)
			return !slices.Contains(info.SupportedInputModalities, modality)
		})
		if !slices.Contains(info.SupportedInputModalities, "image") {
			delete(entry, "supports_image_detail_original")
		}
	}
	if info.Thinking == nil || len(info.Thinking.Levels) == 0 {
		return
	}
	raw, _ := entry["supported_reasoning_levels"].([]any)
	levels := make([]string, 0, len(raw))
	for _, value := range raw {
		item, _ := value.(map[string]any)
		if level := stringModelValue(item, "effort"); level != "persistent" && level != "ultra" {
			levels = append(levels, level)
		}
	}
	if !slices.Equal(levels, info.Thinking.Levels) {
		previous := stringModelValue(entry, "default_reasoning_level")
		applyCodexClientThinkingMetadata(entry, info.Thinking)
		if slices.Contains(info.Thinking.Levels, previous) {
			entry["default_reasoning_level"] = previous
		}
	}
}

func filterCodexAudio(entry map[string]any) {
	if values, ok := entry["input_modalities"].([]any); ok {
		entry["input_modalities"] = slices.DeleteFunc(values, func(value any) bool { return value == "audio" })
	}
}

func removePersistentInstructions(entry map[string]any) {
	messages, _ := entry["model_messages"].(map[string]any)
	// Legacy templates also carry standalone instructions independently of a budget.
	if messages["persistent_turn_budget"] != nil {
		delete(messages, "persistent_instructions")
	}
	delete(messages, "persistent_turn_budget")
}
func filterCodexLegacyTools(entry map[string]any) {
	if tools, ok := entry["experimental_supported_tools"].([]any); ok {
		entry["experimental_supported_tools"] = slices.DeleteFunc(tools, func(v any) bool { return v == "clock" })
	}
}

// Gate on the downstream version. An operator's outbound User-Agent is unrelated.
func filterCodexPickerCapabilities(entry map[string]any, extended, modern bool) {
	if modern {
		return
	}
	filterCodexAudio(entry)
	filterCodexLegacyTools(entry)
	removePersistentInstructions(entry)
	if levels, ok := entry["supported_reasoning_levels"].([]any); ok {
		entry["supported_reasoning_levels"] = slices.DeleteFunc(levels, func(item any) bool {
			v, _ := item.(map[string]any)
			level := stringModelValue(v, "effort")
			return level == "persistent" || (!extended && (level == "max" || level == "ultra"))
		})
		sanitizeCodexClientReasoningMetadata(entry)
	}
}
