package helps

import (
	"bytes"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

type codexEfforts struct {
	top, update               string
	renewal, activated, clock bool
	parent                    deadlineHash
	fresh                     bool
}

func (s codexEfforts) effective() (string, bool) {
	// A public persistent request already selected its mode at the root.
	if s.activated || s.top == "persistent" {
		return "persistent", false
	}
	if s.update != "" {
		return s.update, true
	}
	return s.top, false
}

func (s codexEfforts) protocol(native bool) usage.PersistentProtocol {
	if s.activated || s.renewal {
		if s.activated && s.top != "" {
			return usage.PersistentConflict
		}
		return usage.PersistentResponses
	}
	value, _ := s.effective()
	return persistentEffort(value, native)
}

func persistentEffort(effort string, native bool) usage.PersistentProtocol {
	if effort == "disabled" && native {
		return usage.PersistentCodex
	}
	if effort == "persistent" {
		return usage.PersistentExplicit
	}
	return usage.PersistentUnset
}

// Only the hosted tool declaration qualifies. A function named clock or a
// clock in a message or a tool schema says nothing about the public protocol.
func usageClockTool(raw []byte) bool {
	c := codexUsageCursor(raw)
	if !c.consume('[') {
		return false
	}
	for !c.consume(']') {
		if codexUsagePath(c.value(), "type") == "clock" {
			return true
		}
		if !c.consume(',') {
			break
		}
	}
	return false
}

// Never retain a borrowed view of the request, including for future levels.
func usageEffortValue(value string) string {
	level := strings.TrimSpace(value)
	if len(level) > 64 || strings.ContainsAny(level, "\r\n\x00") {
		return ""
	}
	if effort := usage.ParseEffort(level); effort != usage.EffortUnknown {
		return effort.String()
	}
	return strings.Clone(strings.ToLower(level))
}

func codexUsageReasoning(raw []byte) (effort string, persistent bool) {
	if len(raw) == 0 || raw[0] != '{' {
		return
	}
	_ = visitCodexTopLevelFields(raw, func(key, value []byte) {
		switch codexUsageLabel(key) {
		case "effort":
			if len(value) <= 6*64+2 {
				effort = usageEffortValue(codexUsageLabel(value))
			}
		case "experimental":
			persistent = codexUsagePath(value, "persistent", "deadline") == "24h"
		}
	})
	return
}

// Inspect only immediate input items. Check for a new turn during the update
// walk, and only for requests that can actually inherit a deadline.
func usageInputSettings(input []byte, checkUpdates, checkTurn bool) (last string, renewal, fresh bool) {
	if len(input) == 0 {
		return
	}
	if len(input) < 2 || input[0] != '[' || input[len(input)-1] != ']' {
		return "", false, checkTurn
	}
	// Both controls use ASCII labels. An escaped spelling must reach the
	// parser, but ordinary tool results can skip the item walk altogether.
	c := codexUsageCursor(input)
	c.consume('[')
	if len(c) == 0 || c[0] == ']' {
		return
	}
	escaped := util.ContainsRequestToken(input, `\u00`)
	updates := checkUpdates && (escaped || (len(input) < 16<<10 || bytes.Contains(input, []byte("reasoning"))) &&
		util.ContainsRequestToken(input, `"configuration_update"`))
	if checkTurn && !escaped && c[0] == '{' {
		_, rest, role := bytes.Cut(input, []byte(`role"`))
		checkTurn = role && bytes.Contains(rest, []byte(`"user"`))
	}
	if !updates && !checkTurn {
		return
	}
	for !c.consume(']') {
		if len(c) == 0 {
			return "", false, checkTurn
		}
		start := c
		if checkTurn && c[0] != '{' {
			fresh = true
		}
		var kind, reasoning []byte
		c.object(func(key string) {
			value := c.value()
			switch key {
			case "role":
				if checkTurn && codexUsageLabel(value) == "user" {
					fresh = true
				}
			case "type":
				if kind == nil {
					kind = value
				}
			case "reasoning":
				if reasoning == nil {
					reasoning = value
				}
			}
		})
		if !updates && fresh {
			return
		}
		if updates && reasoning != nil && codexUsageLabel(kind) == "configuration_update" && gjson.ValidBytes(start[:len(start)-len(c)]) {
			effort, renew := codexUsageReasoning(reasoning)
			if effort != "" {
				last = effort
			}
			renewal = renewal || renew
		}
		if !c.consume(',') {
			if !c.consume(']') {
				return "", false, checkTurn
			}
			break
		}
	}
	return
}

// Borrowed only while observing one request. Never store these slices on the
// reporter or on the connection. A repeated parent cannot identify a branch.
type codexUsageRequest struct {
	reasoning, input, tools, parent []byte
	ambiguous                       bool
}

func readCodexUsageRequest(payload []byte) (v codexUsageRequest) {
	c := codexUsageCursor(payload)
	c.object(func(key string) {
		if key == "input" && v.input == nil {
			v.input = c.requestInput()
			return
		}
		value := c.value()
		switch key {
		case "reasoning":
			if v.reasoning == nil {
				v.reasoning = value
			}
		case "previous_response_id":
			v.ambiguous = v.ambiguous || v.parent != nil
			v.parent = value
		case "tools":
			if v.tools == nil {
				v.tools = value
			}
		case "input":
			v.ambiguous = true
		}
	})
	if len(c) != 0 {
		return codexUsageRequest{}
	}
	return v
}

// Large tool results often form the last or only array. If the remainder
// has exactly one pair of brackets they must delimit this array. Nested
// arrays and brackets inside quoted text fall back to the JSON scanner.
func (c *codexUsageCursor) requestInput() []byte {
	raw := *c
	if len(raw) >= 16<<10 && raw[0] == '[' {
		if end := bytes.IndexByte(raw, ']'); end > 0 && bytes.IndexByte(raw[end+1:], ']') < 0 &&
			bytes.IndexByte(raw[1:end], '[') < 0 {
			*c = raw[end+1:]
			return raw[:end+1]
		}
	}
	return c.value()
}

func codexUsageEfforts(payload []byte) codexEfforts {
	return readCodexEfforts(payload, false)
}

func readCodexEfforts(payload []byte, httpLink bool) (s codexEfforts) {
	payload = bytes.TrimSpace(payload)
	if len(payload) < 2 || payload[0] != '{' || payload[len(payload)-1] != '}' {
		return s
	}
	if len(payload) >= 16<<10 && !httpLink &&
		!util.JSONMayContainAnyField(payload, "effort", "persistent") {
		return s
	}
	v := readCodexUsageRequest(payload)
	s.top, s.activated = codexUsageReasoning(v.reasoning)
	if httpLink && !v.ambiguous && v.parent != nil {
		s.parent = deadlineID(deadlineString(v.parent))
	}
	// An update can supersede a fixed baseline. Only a top-level conflict
	// rules out a continuation before the updates have been read.
	checkTurn := s.parent != (deadlineHash{}) && !(s.activated && s.top != "")
	s.update, s.renewal, s.fresh = usageInputSettings(v.input, true, checkTurn)
	if s.activated || s.renewal {
		s.clock = usageClockTool(v.tools)
	}
	return s
}

func sameUsageBody(a, b []byte) bool {
	return len(a) == len(b) && unsafe.SliceData(a) == unsafe.SliceData(b)
}

// SetCodexClientRequest runs before thinking and payload policy. The stream
// entry may already have a translated req.Payload alongside the client body.
func (r *UsageReporter) SetCodexClientRequest(req core.Request, opts core.Options, transport usage.Transport) {
	body := opts.OriginalRequest
	if len(body) == 0 {
		body = req.Payload
	}
	r.upstreamTransport = transport
	switch from := opts.SourceFormat.String(); from {
	case "openai":
		if len(body) < 16<<10 || util.JSONMayContainAnyField(body, "reasoning_effort") {
			r.execution.ClientEffort = usage.ParseEffort(codexUsagePath(bytes.TrimSpace(body), "reasoning_effort"))
			r.persistent.Client = persistentEffort(r.execution.ClientEffort.String(), r.provider == "codex")
		}
	case "gemini", "claude":
		r.execution.ClientEffort = codexTranslatedClientEffort(body, from)
	default:
		settings := codexUsageEfforts(body)
		// Capture the client's own declaration separately from replayed history.
		r.persistent.Client = settings.protocol(r.provider == "codex")
		r.persistent.ClientRenewal, r.persistent.ClientClock = settings.renewal, settings.clock
		// An incremental client frame may have been expanded with its replay
		// history. Never replace a new explicit choice with an older update.
		if settings.update == "" && !sameUsageBody(body, req.Payload) &&
			(from == "codex" || from == "openai-response") && thinking.MayContainCodexUpdate(req.Payload) {
			replayed := codexUsageEfforts(req.Payload)
			settings.update = replayed.update
			settings.renewal = settings.renewal || replayed.renewal
		}
		r.execution.ClientEffort = usage.ParseEffort(settings.top)
		r.execution.ClientUpdate = usage.ParseEffort(settings.update)
		r.execution.RenewalRequested = settings.renewal
	}
}

// Read only the source protocol's controls, skipping message history once.
func codexTranslatedClientEffort(payload []byte, from string) usage.Effort {
	var settings, output []byte
	_ = visitCodexTopLevelFields(bytes.TrimSpace(payload), func(key, raw []byte) {
		switch codexUsageLabel(key) {
		case "thinking":
			if from == "claude" {
				settings = raw
			}
		case "output_config":
			output = raw
		case "generationConfig", "generation_config":
			if from == "gemini" {
				settings = raw
			}
		}
	})
	budget := func(value gjson.Result) usage.Effort {
		if value.Type != gjson.Number {
			return usage.EffortUnset
		}
		level, _ := thinking.ConvertBudgetToLevel(int(value.Int()))
		return usage.ParseEffort(level)
	}
	if from == "claude" {
		if codexUsagePath(settings, "type") == "disabled" {
			return usage.EffortNone
		}
		if level := codexUsagePath(output, "effort"); level != "" {
			return usage.ParseEffort(level)
		}
		return budget(gjson.Get(unsafe.String(unsafe.SliceData(settings), len(settings)), "budget_tokens"))
	}
	view := unsafe.String(unsafe.SliceData(settings), len(settings))
	for _, prefix := range []string{"", "thinkingConfig.", "thinking_config."} {
		for _, key := range []string{"thinkingLevel", "thinking_level"} {
			if value := gjson.Get(view, prefix+key); value.Type == gjson.String && value.Str != "" {
				return usage.ParseEffort(value.Str)
			}
		}
		for _, key := range []string{"thinkingBudget", "thinking_budget"} {
			if value := gjson.Get(view, prefix+key); value.Type == gjson.Number {
				return budget(value)
			}
		}
	}
	return usage.EffortUnset
}

// ObserveCodexPayload compares the two sides of the actual policy application.
// An unrelated rule, a same-value write or a tier edit proves no effort change.
func (r *UsageReporter) ObserveCodexPayload(cfg *config.Config, before, after []byte) {
	if cfg == nil || sameUsageBody(before, after) {
		return
	}
	p := &cfg.Payload
	if len(p.Default)+len(p.DefaultRaw)+len(p.Override)+len(p.OverrideRaw)+len(p.Replace)+len(p.Filter) == 0 {
		return
	}
	a, b := codexUsageEfforts(before), codexUsageEfforts(after)
	if a.top != b.top || a.update != b.update || a.activated != b.activated || a.renewal != b.renewal || a.clock != b.clock {
		r.execution.Transform = usage.TransformPayload
	}
}

// ObserveCodexThinking requires an actual change at the thinking stage. A
// model name alone cannot prove a suffix ran, particularly on compact calls.
func (r *UsageReporter) ObserveCodexThinking(model string, before, after []byte) {
	if sameUsageBody(before, after) {
		return
	}
	suffix := thinking.ParseSuffix(model)
	if !suffix.HasSuffix {
		return
	}
	_, level := thinking.ParseLevelSuffix(suffix.RawSuffix)
	_, special := thinking.ParseSpecialSuffix(suffix.RawSuffix)
	_, budget := thinking.ParseNumericSuffix(suffix.RawSuffix)
	if level || special || budget {
		a, b := codexUsageEfforts(before), codexUsageEfforts(after)
		if b.top != "" && b.update == "" && (a.top != b.top || a.update != "") {
			r.execution.Transform = usage.TransformSuffix
		}
	}
}

// SetCodexOutbound captures the wire settings independently of the legacy
// effective value. An update folded into the baseline is visible on both sides.
func (r *UsageReporter) SetCodexOutbound(body []byte, from string) {
	r.effectiveServiceTier = usage.PayloadServiceTier(body)
	// A native Responses request may also be sent by an OpenAI-compatible
	// provider. Only Codex assigns persistent semantics to "disabled".
	r.SetTranslatedReasoningEffort(body, "codex")
	e := &r.execution
	if e.Transform != usage.TransformUnset || e.ClientEffort == e.OutboundEffort && e.ClientUpdate == e.OutboundUpdate {
		return
	}
	switch {
	case e.OutboundEffort == usage.EffortUnset && e.OutboundUpdate == usage.EffortUnset:
		e.Transform = usage.TransformRemoved
	case e.ClientUpdate != usage.EffortUnset && e.ClientUpdate == e.OutboundEffort && e.OutboundUpdate == usage.EffortUnset:
		e.Transform = usage.TransformCompatibility
	case e.ClientEffort == usage.EffortUnset && e.ClientUpdate == usage.EffortUnset:
		if (from == "openai" || from == "gemini" || from == "claude") && e.OutboundEffort == usage.EffortMedium {
			e.Transform = usage.TransformCompatibility
		}
	case e.ClientEffort != usage.EffortUnknown && e.OutboundEffort != usage.EffortUnknown &&
		e.ClientUpdate != usage.EffortUnknown && e.OutboundUpdate != usage.EffortUnknown:
		e.Transform = usage.TransformNormalized
	}
}
