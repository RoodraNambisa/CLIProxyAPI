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
	root := gjson.ParseBytes(payload)
	kind := root.Get("type").String()
	if kind == "message_start" {
		return root.Get("message.usage"), kind
	}
	return root.Get("usage"), kind
}

// Merge partial Messages counters before computing inclusive totals. A missing
// field keeps its previous value, while an explicit zero replaces that value.
type claudeStreamUsage struct {
	counters translatorcommon.ClaudeUsage
	done     bool
}

func (s *claudeStreamUsage) observe(line []byte, detail *usage.Detail, observed *bool) {
	if s.done {
		return
	}
	node, kind := claudeStreamUsageNode(line)
	if kind == "message_stop" {
		s.done = true
		return
	}
	if kind == "message_start" {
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
	*detail = responseMetadata(jsonPayload(line), *detail)
	*observed = *observed || detail.ResponseModel != "" || detail.ResponseServiceTier != ""
}

// ObserveClaudeStreamUsage records a partial Messages snapshot until message_stop.
func (r *UsageReporter) ObserveClaudeStreamUsage(line []byte) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.published {
		r.claudeUsage.observe(line, &r.observedDetail, &r.observed)
	}
}
