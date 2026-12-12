package openai

import (
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func applyCodexClientWorkModes(entry map[string]any, id string, info *registry.ModelInfo, providers codexClientModelProvidersFunc, named bool) {
	native := true
	if providers != nil {
		ps := providers(id)
		native = len(ps) == 1 && strings.EqualFold(ps[0], "codex")
	}
	if !native {
		entry["use_responses_lite"] = false
		entry["supports_reasoning_effort_updates"] = false
	}
	if native && info != nil && (info.UserDefined || info.UpstreamID != "" || info.SupportConfigurationUpdate) {
		entry["supports_reasoning_effort_updates"] = info.SupportConfigurationUpdate
	}
	if named && (info == nil || info.Thinking == nil && !info.UserDefined) {
		info = registry.LookupStaticModelInfo(id)
	}
	var ultra, persistent bool
	if info != nil && info.Thinking != nil {
		ultra = slices.Contains(info.Thinking.Modes, "ultra") || slices.Contains(info.Thinking.Levels, "ultra")
		persistent = native && slices.Contains(info.Thinking.Modes, "persistent")
	}
	messages, _ := entry["model_messages"].(map[string]any)
	budget, _ := messages["persistent_turn_budget"].(map[string]any)
	persistent = persistent && stringModelValue(messages, "persistent_instructions") != "" && intModelValue(budget, "budget_seconds") > 0
	raw, ok := entry["supported_reasoning_levels"].([]any)
	if !ok {
		return
	}
	levels := raw[:0]
	haveUltra, havePersistent := false, false
	for _, v := range raw {
		item, _ := v.(map[string]any)
		switch stringModelValue(item, "effort") {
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
		}
		levels = append(levels, v)
	}
	if len(levels) > 0 {
		if ultra && !haveUltra {
			levels = append(levels, map[string]any{"effort": "ultra", "description": codexClientReasoningDescription("ultra")})
		}
		if persistent && !havePersistent {
			levels = append(levels, map[string]any{"effort": "persistent", "description": codexClientReasoningDescription("persistent")})
		}
	}
	entry["supported_reasoning_levels"] = levels
	if !persistent {
		removePersistentInstructions(entry)
	}
	if !named || !native {
		filterCodexLegacyTools(entry)
		filterCodexAudio(entry)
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
