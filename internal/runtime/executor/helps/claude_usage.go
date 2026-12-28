package helps

import (
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func claudeUsageDetail(value translatorcommon.ClaudeUsage) usage.Detail {
	input, output, total := value.Totals()
	return usage.Detail{
		InputTokens: input, OutputTokens: output, TotalTokens: total,
		CachedTokens: value.CacheReadTokens, CacheCreationTokens: value.CacheCreationTokens,
		ReasoningTokens: value.ReasoningTokens,
	}
}

func claudeStreamUsageNode(line []byte) (gjson.Result, string) {
	payload := jsonPayload(line)
	if !gjson.ValidBytes(payload) {
		return gjson.Result{}, ""
	}
	kind := gjson.GetBytes(payload, "type").String()
	return claudeEventUsage(payload, kind), kind
}

func claudeEventUsage(payload []byte, kind string) gjson.Result {
	if kind == "message_start" {
		return gjson.GetBytes(payload, "message.usage")
	}
	return gjson.GetBytes(payload, "usage")
}

// Merge partial Messages counters before computing inclusive totals. A missing
// field keeps its previous value, while an explicit zero replaces that value.
type claudeStreamUsage struct {
	counters translatorcommon.ClaudeUsage
	done     bool
	stop     usage.IncompleteReason
}

func (s *claudeStreamUsage) observe(line []byte, detail *usage.Detail, observed *bool) {
	if s.done {
		return
	}
	node, kind := claudeStreamUsageNode(line)
	s.merge(jsonPayload(line), node, kind, detail, observed)
}

func (s *claudeStreamUsage) merge(payload []byte, node gjson.Result, kind string, detail *usage.Detail, observed *bool) {
	if s.done {
		return
	}
	if kind == "message_stop" {
		s.done = true
		return
	}
	if kind == "message_delta" {
		if reason := gjson.GetBytes(payload, "delta.stop_reason").Str; reason != "" {
			s.stop = usage.ParseIncompleteReason(translatorcommon.ClaudeIncompleteReason(reason))
		}
	}
	if kind == "message_start" {
		s.stop = usage.IncompleteUnset
		s.counters = translatorcommon.ClaudeUsage{}
		*detail, *observed = usage.Detail{}, false
	} else if !node.Exists() {
		return
	}
	if s.counters.Merge(node) {
		totals := claudeUsageDetail(s.counters)
		preserveResponseMetadata(&totals, *detail)
		*detail, *observed = totals, true
	}
	*detail = responseMetadata(payload, *detail)
	*observed = *observed || detail.ResponseModel != "" || detail.ResponseServiceTier != ""
}

// ObserveClaudeStreamUsage records a partial Messages snapshot until message_stop.
func (r *UsageReporter) ObserveClaudeStreamUsage(line []byte) {
	_, _ = r.ObserveClaudeStreamEvent(line)
}

// ObserveClaudeMessageStop handles buffered Messages. A streaming delta is
// only provisional until its message_stop has arrived.
func (r *UsageReporter) ObserveClaudeMessageStop(data []byte) {
	if r == nil {
		return
	}
	reason := translatorcommon.ClaudeIncompleteReason(gjson.GetBytes(data, "stop_reason").Str)
	if reason == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.published {
		r.recordClaudeStop(usage.ParseIncompleteReason(reason))
	}
}

func (r *UsageReporter) recordClaudeStop(reason usage.IncompleteReason) {
	if reason != usage.IncompleteUnset && r.responseExecution.Status == usage.StatusUnset {
		r.responseExecution.Status = usage.StatusIncomplete
		r.responseExecution.IncompleteReason = reason
	}
}
