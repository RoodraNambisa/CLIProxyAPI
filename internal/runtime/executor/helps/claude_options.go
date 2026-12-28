package helps

import (
	"regexp"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var claudeAdaptiveToolModel = regexp.MustCompile(`^claude-(?:opus|sonnet)-5[.-]([56])(?:-(?:high|reasoning))?(?:-[0-9]{8})?(?:\[[^\[\]]+\])?$`)

// NormalizeClaudeModelOptions uses the selected provider ID. It runs before
// explicit payload rules so administrators retain their configured overrides.
func NormalizeClaudeModelOptions(model string, body []byte) []byte {
	model = strings.TrimSpace(model)
	model = strings.ToLower(model[strings.LastIndexByte(model, '/')+1:])
	version := claudeAdaptiveToolModel.FindStringSubmatch(model)
	if version == nil {
		return body
	}
	switch gjson.GetBytes(body, "tool_choice.type").Str {
	case "any", "tool":
		body, _ = sjson.SetBytes(body, "tool_choice.type", "auto")
		body, _ = sjson.DeleteBytes(body, "tool_choice.name")
	}
	if version[1] == "6" {
		switch gjson.GetBytes(body, "thinking.type").Str {
		case "disabled":
			if !gjson.GetBytes(body, "output_config.effort").Exists() {
				body, _ = sjson.SetBytes(body, "output_config.effort", "low")
			}
			fallthrough
		case "auto", "between_tools", "enabled":
			body, _ = sjson.SetBytes(body, "thinking.type", "adaptive")
			fallthrough
		case "adaptive":
			body, _ = sjson.DeleteBytes(body, "thinking.budget_tokens")
		}
	}
	return body
}
