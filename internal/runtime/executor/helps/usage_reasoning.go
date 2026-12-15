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
		settings := readCodexEfforts(payload, r.canLinkHTTP())
		r.effort, r.effortUpdate = settings.effective()
		r.execution.OutboundEffort = usage.ParseEffort(settings.top)
		r.execution.OutboundUpdate = usage.ParseEffort(settings.update)
		r.execution.RenewalRequested = r.execution.RenewalRequested || settings.renewal
		r.persistent.Outbound = settings.protocol(r.provider == "codex")
		r.persistent.OutboundRenewal, r.persistent.Clock = settings.renewal, settings.clock
		r.newUserTurn = settings.fresh
		r.prepareDeadlineLink(settings)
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
	// A WS parent can be disproved while an auxiliary record is read.
	r.mu.Lock()
	effort = r.effort
	r.mu.Unlock()
	switch effort {
	case "disabled":
		if r.provider == "codex" {
			return "", "persistent"
		}
	case "persistent", "ultra":
		return "", effort
	}
	return effort, ""
}

// CodexUsageTurns belongs to one upstream connection. The session serializes
// access. Keep only the last 128 response links, never the transcript. A
// per-request baseline is useful for comparison but must never be inherited.
type CodexUsageTurns struct {
	scope deadlineHash
	links map[string]codexUsageTurn
	order []string
	next  int
}

type codexUsageTurn struct {
	setting   string
	deadline  int64
	update    bool
	ambiguous bool
}

const maxUsageTurns = 128

// The connection is the first boundary. Also bind updates to the client,
// selected credential and model in case any of them changes on a live socket.
func (r *UsageReporter) turnScope() deadlineHash {
	return deadlineScope(r.authID, r.authIndex, r.apiKey, r.model, r.correlation.SessionID)
}

func (t *CodexUsageTurns) Inherit(r *UsageReporter, body []byte) {
	if len(t.links) == 0 || !util.JSONMayContainAnyField(body, "previous_response_id") {
		return
	}
	v := readCodexUsageRequest(bytes.TrimSpace(body))
	if !v.ambiguous {
		t.inherit(r, deadlineString(v.parent), v.input)
	}
}

// InheritFrom also accepts the verified parent of a steer successor.
func (t *CodexUsageTurns) InheritFrom(r *UsageReporter, id string) {
	t.inherit(r, id, nil)
}

func (t *CodexUsageTurns) inherit(r *UsageReporter, id string, input []byte) {
	previous, ok := t.links[id]
	if !ok || previous.ambiguous || id == "" || t.scope != r.turnScope() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.published {
		return
	}
	l := r.deadlineLink()
	if l.turns != nil {
		// A replay must not replace the effort saved before inheritance.
		if l.turns != t || l.parent != deadlineID(id) {
			l.invalid = true
			r.discardTurnInheritance()
		}
		return
	}
	l.parent, l.turns, l.originalEffort = deadlineID(id), t, r.effort
	if l.invalid || l.contradictsParent() {
		l.invalid = true
		return
	}
	r.previousEffort = usage.ParseEffort(previous.setting)
	// A timed-out persistent update cannot establish the next turn's mode.
	// Independent effort levels still survive as session settings.
	expired := previous.deadline > 0 && previous.deadline <= r.requestedAt.Unix()
	if expired && (previous.setting == "disabled" || previous.setting == "persistent") {
		return
	}
	explicit := r.effortUpdate || r.execution.ClientUpdate != usage.EffortUnset ||
		r.execution.Transform == usage.TransformPayload || r.execution.Transform == usage.TransformSuffix
	if !explicit && previous.update && previous.setting != "" && r.effort != "persistent" {
		r.effort, r.effortUpdate = previous.setting, true
		r.execution.EffortSource = usage.SourcePreviousResponse
	}
	// An explicit update may repeat "disabled" without changing the turn.
	// A duration alone never establishes a new absolute time.
	if previous.deadline > 0 && !expired && r.permitsDeadlineContinuation() {
		if _, _, fresh := usageInputSettings(input, false, true); !fresh {
			applyLinkedDeadline(&r.execution, previous.deadline, r.requestedAt)
		}
	}
}

// Retract only the fields borrowed from the parent. The current frame and
// the upstream's own deadline remain independent evidence.
func (r *UsageReporter) discardTurnInheritance() {
	if r.link.turns == nil {
		return
	}
	r.previousEffort = usage.EffortUnset
	if r.execution.EffortSource == usage.SourcePreviousResponse {
		r.effort, r.effortUpdate = r.link.originalEffort, false
		r.setEffortSource()
	}
	if r.execution.DeadlineReason == usage.DeadlineInherited {
		r.execution.DeadlineAt, r.execution.DeadlineReason = 0, usage.DeadlineUnset
	}
}

func canContinueTurn(status usage.ResponseStatus, steered bool) bool {
	return status == usage.StatusCompleted || status == usage.StatusIncomplete && steered
}

func (t *CodexUsageTurns) Remember(r *UsageReporter, event []byte) {
	id := usageString(event, 512, "response.id")
	if id == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	deadline, status, steered := r.responseExecution.DeadlineAt, r.responseExecution.Status, r.steered
	if deadline <= 0 {
		deadline = r.execution.DeadlineAt
	}
	l := r.deadlineLink()
	// Replaying an already settled turn cannot rename it or reset a newer scope.
	if l.remembered && status != usage.StatusUnset {
		return
	}
	if scope := r.turnScope(); t.scope != scope {
		*t = CodexUsageTurns{scope: scope}
	}
	l.turns = nil
	hash := deadlineID(id)
	previous, duplicate := t.links[id]
	if duplicate && (previous.ambiguous || !l.remembered || l.id != hash) {
		t.links[id] = codexUsageTurn{ambiguous: true}
		return
	}
	if l.invalid || !l.remembered && l.id != (deadlineHash{}) && l.id != hash ||
		status != usage.StatusUnset && !canContinueTurn(status, steered) {
		return
	}
	l.id, l.remembered = hash, true
	if t.links == nil {
		t.links = make(map[string]codexUsageTurn)
	}
	if !duplicate {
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
