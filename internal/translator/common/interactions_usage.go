package common

import "github.com/tidwall/gjson"

// InteractionsUsage returns usage from the supported Interactions response envelopes.
func InteractionsUsage(root gjson.Result) gjson.Result {
	node, _ := InteractionsUsageWithPath(root)
	return node
}

// InteractionsUsageWithPath also identifies the envelope for translated updates.
func InteractionsUsageWithPath(root gjson.Result) (gjson.Result, string) {
	for _, path := range []string{
		"interaction.usage",
		"usage",
		"interaction.total_usage",
		"total_usage",
		"metadata.total_usage",
		"metadata.usage",
		"interaction.metadata.total_usage",
		"interaction.metadata.usage",
	} {
		if value := root.Get(path); value.IsObject() {
			return value, path
		}
	}
	return gjson.Result{}, ""
}

// InteractionsInputTokens folds separately reported tool prompts into OpenAI's input total.
func InteractionsInputTokens(usage gjson.Result) (int64, bool) {
	input := firstInteractionsCount(usage, "input_tokens", "prompt_tokens", "total_input_tokens")
	tool := firstInteractionsCount(usage, "tool_use_tokens", "total_tool_use_tokens", "toolUseTokens", "totalToolUseTokens")
	return SumPositiveTokenCounts(input.Int(), tool.Int()), input.Exists() || tool.Exists()
}

// InteractionsOutputTokens includes reasoning once. Native Interactions reports
// separate counts, while bridged totals may already include the thought tokens.
func InteractionsOutputTokens(usage gjson.Result) (int64, bool) {
	output := firstInteractionsCount(usage, "output_tokens", "completion_tokens", "total_output_tokens")
	thought := firstInteractionsCount(usage, "reasoning_tokens", "thoughtsTokenCount", "total_thought_tokens")
	visible, reasoning := max(0, output.Int()), max(0, thought.Int())
	if reasoning == 0 || visible == 0 {
		return max(visible, reasoning), output.Exists() || thought.Exists()
	}
	total := firstInteractionsCount(usage, "total_tokens", "totalTokenCount").Int()
	if total > 0 {
		tool := firstInteractionsCount(usage, "tool_use_tokens", "total_tool_use_tokens", "toolUseTokens", "totalToolUseTokens").Int()
		for _, key := range []string{"input_tokens", "total_input_tokens", "prompt_tokens"} {
			if input := usage.Get(key); input.Exists() {
				if total == SumPositiveTokenCounts(input.Int(), visible) || total == SumPositiveTokenCounts(input.Int(), tool, visible) {
					return visible, true
				}
			}
		}
	} else if visible >= reasoning && !usage.Get("total_output_tokens").Exists() && !usage.Get("total_thought_tokens").Exists() {
		// Short OpenAI-style fields are inclusive unless the reasoning alone
		// exceeds the output, in which case the counters must be independent.
		return visible, true
	}
	return SumPositiveTokenCounts(visible, reasoning), true
}

// InteractionsNonReasoningTokens converts an inclusive OpenAI output total into
// the independent output bucket used alongside Interactions reasoning counts.
func InteractionsNonReasoningTokens(output, reasoning int64) int64 {
	if output <= 0 || reasoning >= output {
		return 0
	}
	return output - max(0, reasoning)
}

func firstInteractionsCount(usage gjson.Result, paths ...string) gjson.Result {
	for _, path := range paths {
		if value := usage.Get(path); value.Exists() && value.Type != gjson.Null {
			return value
		}
	}
	return gjson.Result{}
}
