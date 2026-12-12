package thinking

import (
	"strings"

	"github.com/tidwall/gjson"
)

func ClaudeEffortDirective(body []byte) string {
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "thinking.type").String())) {
	case "disabled", "between_tools":
		return ""
	}
	messages := gjson.GetBytes(body, "messages")
	if !messages.IsArray() {
		return ""
	}
	var effort string
	messages.ForEach(func(_, message gjson.Result) bool {
		if !strings.EqualFold(strings.TrimSpace(message.Get("role").String()), "system") {
			return true
		}
		value := message.Get("output_config.effort")
		if value.Type == gjson.String {
			if normalized := strings.ToLower(strings.TrimSpace(value.String())); normalized != "" {
				effort = normalized
			}
		}
		return true
	})
	return effort
}
