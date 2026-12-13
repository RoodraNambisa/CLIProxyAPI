package helps

import (
	"bytes"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
)

// Only the final outbound payload is evidence of a provider's reasoning setting.
// A configuration update persists on continuations. A baseline is per turn.
func translatedUsageEffort(payload []byte, format string) (string, bool) {
	// Every effort path below has at least one of these keys. Scan for
	// protocol fields once before searching the whole transcript per format.
	if len(payload) >= 16<<10 && !util.JSONMayContainAnyField(payload, "reasoning", "reasoning_effort", "thinking", "output_config", "generationConfig", "generation_config") {
		return "", false
	}
	if format == "codex" && bytes.Contains(payload, []byte("persistent")) && gjson.GetBytes(payload, "reasoning.experimental.persistent.deadline").Exists() {
		return "persistent", false
	}
	if thinking.MayContainCodexUpdate(payload) && gjson.ValidBytes(payload) {
		var last string
		if input := gjson.Get(unsafe.String(unsafe.SliceData(payload), len(payload)), "input"); input.IsArray() {
			input.ForEach(func(_, item gjson.Result) bool {
				if item.Get("type").Str == "configuration_update" {
					value := item.Get("reasoning.effort")
					if effort := strings.TrimSpace(value.Str); value.Type == gjson.String && effort != "" && len(effort) <= 64 {
						last = effort
					}
				}
				return true
			})
		}
		if last != "" {
			return strings.Clone(strings.ToLower(last)), true
		}
	}
	if format == "claude" && gjson.GetBytes(payload, "thinking.type").Str == "disabled" {
		return "none", false
	}
	if bytes.Contains(payload, []byte("effort")) {
		if value := usageString(payload, 64, "reasoning.effort", "reasoning_effort", "output_config.effort", "thinking.effort", "request.reasoning.effort"); value != "" {
			return strings.ToLower(value), false
		}
	}
	if bytes.Contains(payload, []byte("thinking")) {
		for _, prefix := range []string{"generationConfig.thinkingConfig.", "request.generationConfig.thinkingConfig.", "generation_config.thinking_config.", "thinking."} {
			if level := usageString(payload, 64, prefix+"thinkingLevel", prefix+"thinking_level"); level != "" {
				return strings.ToLower(level), false
			}
			for _, name := range []string{"thinkingBudget", "thinking_budget", "budget_tokens"} {
				if budget := gjson.GetBytes(payload, prefix+name); budget.Type == gjson.Number {
					effort, _ := thinking.ConvertBudgetToLevel(int(budget.Int()))
					return effort, false
				}
			}
		}
	}
	return "", false
}

func (r *UsageReporter) SetTranslatedReasoningEffort(payload []byte, format string) {
	if r == nil {
		return
	}
	r.effort, r.effortUpdate = translatedUsageEffort(payload, format)
}

func (r *UsageReporter) usageReasoning() (effort, workMode string) {
	switch r.effort {
	case "disabled":
		if r.provider == "codex" {
			return "", "persistent"
		}
	case "persistent", "ultra":
		return "", r.effort
	}
	return r.effort, ""
}

// CodexUsageTurns belongs to one upstream connection. Access is serialized
// by the session. Only explicit updates are inherited, keyed by response ID.
type CodexUsageTurns struct {
	updates map[string]string
	order   []string
}

const maxUsageTurns = 128

func (t *CodexUsageTurns) Inherit(r *UsageReporter, body []byte) {
	if len(t.updates) == 0 || r.effortUpdate {
		return
	}
	if update := t.updates[usageString(body, 512, "previous_response_id")]; update != "" {
		r.effort, r.effortUpdate = update, true
	}
}

func (t *CodexUsageTurns) Remember(r *UsageReporter, event []byte) {
	if !r.effortUpdate && len(t.updates) == 0 {
		return
	}
	id := usageString(event, 512, "response.id")
	if id == "" {
		return
	}
	if t.updates == nil {
		t.updates = make(map[string]string)
	}
	if _, ok := t.updates[id]; !ok {
		if len(t.order) == maxUsageTurns {
			delete(t.updates, t.order[0])
			t.order = t.order[1:]
		}
		t.order = append(t.order, id)
	}
	if r.effortUpdate {
		t.updates[id] = r.effort
	} else {
		t.updates[id] = ""
	}
}
