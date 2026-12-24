package thinking

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ApplyInteractionsFields projects an already normalized level into a native
// request. Automatic effort can still request a summary. A fully disabled
// request must not reactivate thinking by restoring a summary selector.
func ApplyInteractionsFields(body []byte, level string, keepSummary bool) []byte {
	summary := ""
	if keepSummary {
		switch interactionSummary(body, false).Mode {
		case SummaryEnabled:
			summary = "auto"
		case SummaryDisabled:
			summary = "none"
		}
	}
	if util.JSONMayContainAnyField(body, "generationConfig") {
		body = editInteractionFields(body, "generationConfig", "", "")
	}
	return editInteractionFields(body, "generation_config", level, summary)
}

// Top-level compatibility selectors apply during protocol translation only.
func interactionSummary(body []byte, compatibility bool) SummaryConfig {
	if !util.JSONMayContainAnyField(body, "thinking_summaries", "thinkingSummaries", "includeThoughts", "include_thoughts", "summary") {
		return SummaryConfig{}
	}
	for _, path := range []string{"generation_config.thinking_summaries", "generation_config.thinkingSummaries"} {
		if v, ok := interactionsSummaryConfig(body, path); ok {
			return v
		}
	}
	if compatibility {
		if v, ok := interactionsSummaryConfig(body, "reasoning.summary"); ok {
			return v
		}
	}
	value, _ := firstSummaryBoolConfig(body, []string{
		"generation_config.thinking_config.include_thoughts",
		"generation_config.thinking_config.includeThoughts",
		"generation_config.thinkingConfig.include_thoughts",
		"generation_config.thinkingConfig.includeThoughts",
	})
	return value
}

// Operate on the selected object and splice at most once per spelling.
// The legacy camel-case object does not own a nested thinking_config field.
func editInteractionFields(body []byte, path, level, summary string) []byte {
	node := gjson.GetBytes(body, path)
	raw := node.Raw
	if node.IsObject() {
		for _, field := range []string{"thinking_level", "thinkingLevel", "thinking_budget", "thinkingBudget", "thinking_summaries", "thinkingSummaries", "thinking_config", "thinkingConfig"} {
			if path == "generationConfig" && field == "thinking_config" {
				continue
			}
			if node.Get(field).Exists() {
				raw, _ = sjson.Delete(raw, field)
			}
		}
	}
	if level != "" {
		raw, _ = sjson.Set(raw, "thinking_level", level)
	}
	if summary != "" {
		raw, _ = sjson.Set(raw, "thinking_summaries", summary)
	}
	if raw == "" || raw == node.Raw {
		return body
	}
	updated, err := sjson.SetRawBytesOptions(body, path, []byte(raw), &sjson.Options{Optimistic: node.Exists()})
	if err != nil {
		return body
	}
	return updated
}
