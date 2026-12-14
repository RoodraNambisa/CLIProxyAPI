package helps

import (
	"bytes"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

// Only the final outbound payload is evidence of a provider's reasoning setting.
// A configuration update persists on continuations. A baseline is per turn.
func translatedUsageEffort(payload []byte, format string) (string, bool) {
	if format == "codex" {
		return codexUsageEfforts(payload).effective()
	}
	// Every effort path below has at least one of these keys. Scan for
	// protocol fields once before searching the whole transcript per format.
	if len(payload) >= 16<<10 && !util.JSONMayContainAnyField(payload, "reasoning", "reasoning_effort", "thinking", "output_config", "generationConfig", "generation_config") {
		return "", false
	}
	if thinking.MayContainCodexUpdate(payload) && gjson.ValidBytes(payload) {
		if update := codexUsageEfforts(payload).update; update != "" {
			return update, true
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
	if format == "codex" {
		settings := codexUsageEfforts(payload)
		r.effort, r.effortUpdate = settings.effective()
		r.execution.OutboundEffort = usage.ParseEffort(settings.top)
		r.execution.OutboundUpdate = usage.ParseEffort(settings.update)
		r.execution.RenewalRequested = r.execution.RenewalRequested || settings.renewal
	} else {
		r.effort, r.effortUpdate = translatedUsageEffort(payload, format)
		r.execution.OutboundEffort, r.execution.OutboundUpdate = usage.EffortUnset, usage.EffortUnset
		if r.effortUpdate {
			r.execution.OutboundUpdate = usage.ParseEffort(r.effort)
		} else {
			r.execution.OutboundEffort = usage.ParseEffort(r.effort)
		}
	}
	r.setEffortSource()
}

func (r *UsageReporter) setEffortSource() {
	switch {
	case r.effortUpdate:
		r.execution.EffortSource = usage.SourceUpdate
	case r.effort != "":
		r.execution.EffortSource = usage.SourceTopLevel
	default:
		r.execution.EffortSource = usage.SourceUnset
	}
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

// CodexUsageTurns belongs to one upstream connection. The session serializes
// access. Keep only the last 128 response links, never the transcript. A
// per-request baseline is useful for comparison but must never be inherited.
type CodexUsageTurns struct {
	links map[string]codexUsageTurn
	order []string
	next  int
}

type codexUsageTurn struct {
	setting  string
	deadline int64
	update   bool
}

const maxUsageTurns = 128

func (t *CodexUsageTurns) Inherit(r *UsageReporter, body []byte) {
	if len(t.links) == 0 || !util.JSONMayContainAnyField(body, "previous_response_id") {
		return
	}
	t.InheritFrom(r, usageString(body, 512, "previous_response_id"))
}

// InheritFrom also accepts the verified parent of a steer successor.
func (t *CodexUsageTurns) InheritFrom(r *UsageReporter, id string) {
	previous, ok := t.links[id]
	if !ok || id == "" {
		return
	}
	r.previousEffort = usage.ParseEffort(previous.setting)
	if r.effortUpdate || r.execution.ClientUpdate != usage.EffortUnset ||
		r.execution.Transform == usage.TransformPayload || r.execution.Transform == usage.TransformSuffix {
		return
	}
	if previous.update && previous.setting != "" && r.effort != "persistent" {
		r.effort, r.effortUpdate = previous.setting, true
		r.execution.EffortSource = usage.SourcePreviousResponse
	}
	// A duration (including a renewal) never establishes a new absolute time.
	if previous.deadline > 0 && (r.effort == "" || r.effort == "disabled" || r.effort == "persistent") {
		r.execution.DeadlineAt = previous.deadline
		r.execution.DeadlineReason = usage.DeadlineInherited
	}
}

func (t *CodexUsageTurns) Remember(r *UsageReporter, event []byte) {
	r.mu.Lock()
	deadline := r.responseExecution.DeadlineAt
	r.mu.Unlock()
	if deadline <= 0 {
		deadline = r.execution.DeadlineAt
	}
	if r.effort == "" && deadline <= 0 && len(t.links) == 0 {
		return
	}
	id := usageString(event, 512, "response.id")
	if id == "" {
		return
	}
	if t.links == nil {
		t.links = make(map[string]codexUsageTurn)
	}
	if _, ok := t.links[id]; !ok {
		if len(t.order) < maxUsageTurns {
			t.order = append(t.order, id)
		} else {
			delete(t.links, t.order[t.next])
			t.order[t.next] = id
			t.next = (t.next + 1) % maxUsageTurns
		}
	}
	t.links[id] = codexUsageTurn{setting: r.effort, update: r.effortUpdate, deadline: deadline}
}
