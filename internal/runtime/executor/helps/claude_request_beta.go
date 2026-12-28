package helps

import (
	"strings"

	"github.com/tidwall/gjson"
)

const (
	claudeCodeBeta  = "claude-code-20250219"
	claudeOAuthBeta = "oauth-2025-04-20"
)

func hasClaudeCodeBeta(values []string) bool {
	for _, value := range values {
		for beta := range strings.SplitSeq(value, ",") {
			if strings.TrimSpace(beta) == claudeCodeBeta {
				return true
			}
		}
	}
	return false
}

// BetaHeader keeps caller extensions in order and adds the capabilities used
// by the final request. Credential-specific header overrides are applied later.
func (r ClaudeRequest) BetaHeader(oauth, countTokens bool) string {
	var betas []string
	seen := make(map[string]bool)
	add := func(name string) {
		if !seen[name] && (oauth || name != claudeOAuthBeta) {
			seen[name] = true
			betas = append(betas, name)
		}
	}
	merge := func(values []string) {
		for _, value := range values {
			for part := range strings.SplitSeq(value, ",") {
				name := strings.TrimSpace(part)
				if name != "" && !strings.ContainsAny(name, "\r\n\t ") {
					add(name)
				}
			}
		}
	}
	merge(r.Headers.Values("Anthropic-Beta"))
	defaults := len(betas) == 0
	if oauth {
		add(claudeOAuthBeta)
	}
	add("interleaved-thinking-2025-05-14")
	if defaults {
		if entrypoint, _, ok := claudeCodeClient(r.Headers.Get("User-Agent"), r.MinimumPatch); ok && entrypoint == "cli" && !countTokens {
			add("redact-thinking-2026-02-12")
		}
		add("context-management-2025-06-27")
		if !countTokens {
			add("prompt-caching-scope-2026-01-05")
		}
	}
	merge(r.Betas)
	if countTokens {
		add("token-counting-2024-11-01")
	}

	// Index the top level once so each feature check skips large message histories.
	body := gjson.ParseBytes(r.Body).Map()
	body["tools"].ForEach(func(_, tool gjson.Result) bool {
		kind := tool.Get("type").String()
		if strings.HasPrefix(kind, "advisor_") {
			add("advisor-tool-2026-03-01")
		}
		if !countTokens {
			addClaudeCacheBetas(tool.Get("cache_control"), add)
			if strings.HasPrefix(kind, "tool_search_tool_") || tool.Get("defer_loading").Type == gjson.True ||
				tool.Get("input_examples").IsArray() || tool.Get("allowed_callers").IsArray() {
				add("advanced-tool-use-2025-11-20")
			}
			if tool.Get("strict").Type == gjson.True {
				add("structured-outputs-2025-12-15")
			}
		}
		return true
	})
	if countTokens {
		return strings.Join(betas, ",")
	}

	addClaudeTurnBetas(body, add)
	thinking := body["thinking"]
	output := body["output_config"]
	if thinking.Get("type").Str != "disabled" {
		if output.Get("effort").Str != "" {
			add("effort-2025-11-24")
		}
		if thinking.Get("block_binding").IsObject() {
			add("thinking-binding-controls-2026-08-01")
		}
		if thinking.Get("display").Str == "updates" {
			add("thinking-display-updates-2026-08-18")
		}
	}
	if output.Get("format").IsObject() || body["output_format"].IsObject() {
		add("structured-outputs-2025-12-15")
	}
	if strings.EqualFold(strings.TrimSpace(body["speed"].Str), "fast") {
		add("fast-mode-2026-02-01")
	}
	if body["fallbacks"].IsArray() {
		add("server-side-fallback-2026-06-01")
		if oauth {
			add("fallback-credit-2026-06-01")
		}
	}
	if body["fallback_credit_token"].Str != "" {
		add("fallback-credit-2026-06-01")
	}
	if body["diagnostics"].IsObject() {
		add("cache-diagnosis-2026-04-07")
	}
	if body["thread"].IsObject() {
		add("message-threads-2026-08-12")
	}
	return strings.Join(betas, ",")
}

func addClaudeCacheBetas(cache gjson.Result, add func(string)) {
	if cache.Get("ttl").Str == "1h" {
		add("extended-cache-ttl-2025-04-11")
	}
	if cache.Get("evict_on_complete").Type == gjson.True {
		add("prompt-caching-evict-2026-05-12")
	}
}

// Inspect protocol fields only. Text and tool input may contain examples of
// these fields and must not activate a feature.
func addClaudeTurnBetas(body map[string]gjson.Result, add func(string)) {
	addClaudeCacheBetas(body["cache_control"], add)
	body["system"].ForEach(func(_, block gjson.Result) bool {
		addClaudeCacheBetas(block.Get("cache_control"), add)
		return true
	})
	if body["output_config"].Get("timing").IsObject() {
		add("timing-2026-09-09")
	}
	body["messages"].ForEach(func(_, msg gjson.Result) bool {
		output := msg.Get("output_config")
		if output.Get("timing").IsObject() {
			add("timing-2026-09-09")
		}
		if output.Get("effort").Str != "" {
			add("per-turn-control-2026-07-01")
		}
		if msg.Get("clear_at").Str != "" {
			add("mid-conversation-system-clear-at-2026-08-21")
		}
		msg.Get("content").ForEach(func(_, block gjson.Result) bool {
			addClaudeCacheBetas(block.Get("cache_control"), add)
			switch block.Get("type").Str {
			case "tool_addition":
				if block.Get("tool.definition").IsObject() {
					add("inline-tools-2026-09-15")
				}
				add("mid-conversation-tool-changes-2026-07-01")
			case "tool_removal":
				add("mid-conversation-tool-changes-2026-07-01")
			}
			return true
		})
		return true
	})
}
