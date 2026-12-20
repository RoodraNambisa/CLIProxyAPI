package helps

import (
	"bytes"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func ParseCodexUsage(data []byte) (usage.Detail, bool) {
	if !gjson.ValidBytes(data) {
		return usage.Detail{}, false
	}
	node := gjson.GetBytes(data, "response.usage")
	hasTokens := hasOpenAIStyleUsageTokenFields(node)
	var detail usage.Detail
	if hasTokens {
		detail = parseOpenAIStyleUsageNode(node)
	}
	detail = responseMetadata(data, detail)
	return detail, hasTokens || detail.ResponseModel != "" || detail.ResponseServiceTier != ""
}

func ParseCodexImageToolUsage(data []byte) (usage.Detail, bool) {
	usageNode := gjson.ParseBytes(data).Get("response.tool_usage.image_gen")
	if !hasOpenAIStyleUsageTokenFields(usageNode) {
		return usage.Detail{}, false
	}
	detail := parseOpenAIStyleUsageNode(usageNode)
	detail.ResponseModel = usageString([]byte(usageNode.Raw), 512, "model")
	return detail, true
}

func ParseOpenAIUsage(data []byte) usage.Detail {
	if !gjson.ValidBytes(data) {
		return usage.Detail{}
	}
	node := gjson.GetBytes(data, "usage")
	var detail usage.Detail
	if hasOpenAIStyleUsageTokenFields(node) {
		detail = parseOpenAIStyleUsageNode(node)
	}
	return responseMetadata(data, detail)
}

func hasOpenAIStyleUsageTokenFields(usageNode gjson.Result) bool {
	if !usageNode.Exists() || !usageNode.IsObject() {
		return false
	}
	return usageNode.Get("prompt_tokens").Exists() ||
		usageNode.Get("input_tokens").Exists() ||
		usageNode.Get("completion_tokens").Exists() ||
		usageNode.Get("output_tokens").Exists() ||
		usageNode.Get("total_tokens").Exists() ||
		usageNode.Get("prompt_tokens_details.cached_tokens").Exists() ||
		openAIUsageCacheCreationNode(usageNode).Exists() ||
		usageNode.Get("input_tokens_details.cached_tokens").Exists() ||
		usageNode.Get("completion_tokens_details.reasoning_tokens").Exists() ||
		usageNode.Get("output_tokens_details.reasoning_tokens").Exists() || usageNode.Get("reasoning_tokens").Exists() || openAIModalities(usageNode) != (usage.ModalityTokens{})
}

func parseOpenAIStyleUsageNode(usageNode gjson.Result) usage.Detail {
	inputNode := usageNode.Get("prompt_tokens")
	if !inputNode.Exists() {
		inputNode = usageNode.Get("input_tokens")
	}
	outputNode := usageNode.Get("completion_tokens")
	if !outputNode.Exists() {
		outputNode = usageNode.Get("output_tokens")
	}
	detail := usage.Detail{
		ModalityTokens: openAIModalities(usageNode),
		InputTokens:    inputNode.Int(),
		OutputTokens:   outputNode.Int(),
		TotalTokens:    usageNode.Get("total_tokens").Int(),
	}
	cached := usageNode.Get("prompt_tokens_details.cached_tokens")
	if !cached.Exists() {
		cached = usageNode.Get("input_tokens_details.cached_tokens")
	}
	if cached.Exists() {
		detail.CachedTokens = cached.Int()
	}
	cacheCreation := openAIUsageCacheCreationNode(usageNode)
	if cacheCreation.Exists() {
		detail.CacheCreationTokens = cacheCreation.Int()
	}
	reasoning := usageNode.Get("completion_tokens_details.reasoning_tokens")
	if !reasoning.Exists() {
		reasoning = usageNode.Get("output_tokens_details.reasoning_tokens")
	}
	if !reasoning.Exists() {
		reasoning = usageNode.Get("reasoning_tokens")
	}
	if reasoning.Exists() {
		detail.ReasoningTokens = reasoning.Int()
	}
	return detail
}

func ParseOpenAIStreamUsage(line []byte) (usage.Detail, bool) {
	if !bytes.Contains(line, openAIStreamUsageMarker) && !bytes.Contains(line, openAIStreamServiceTierMarker) && !bytes.Contains(line, []byte(`"model`)) && !bytes.Contains(line, []byte(`\u`)) {
		return usage.Detail{}, false
	}
	payload := jsonPayload(line)
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false
	}
	usageNode := gjson.GetBytes(payload, "usage")
	hasTokens := hasOpenAIStyleUsageTokenFields(usageNode)
	if !hasTokens {
		usageNode = gjson.GetBytes(payload, "response.usage")
		hasTokens = hasOpenAIStyleUsageTokenFields(usageNode)
	}
	var detail usage.Detail
	if hasTokens {
		detail = parseOpenAIStyleUsageNode(usageNode)
	}
	detail = responseMetadata(payload, detail)
	return detail, hasTokens || detail.ResponseModel != "" || detail.ResponseServiceTier != ""
}

func openAIUsageCacheCreationNode(node gjson.Result) gjson.Result {
	// Keep the existing local aliases first when an upstream sends conflicting fields.
	for _, path := range []string{
		"input_tokens_details.cache_write_tokens",
		"prompt_tokens_details.cached_creation_tokens",
		"input_tokens_details.cache_creation_tokens",
		"prompt_tokens_details.cache_creation_tokens",
		"prompt_tokens_details.cache_write_tokens",
	} {
		if value := node.Get(path); value.Exists() {
			return value
		}
	}
	return gjson.Result{}
}

func ParseClaudeUsage(data []byte) usage.Detail {
	var value translatorcommon.ClaudeUsage
	value.Merge(gjson.ParseBytes(data).Get("usage"))
	return responseMetadata(data, claudeUsageDetail(value))
}

func ParseClaudeStreamUsage(line []byte) (usage.Detail, bool) {
	node, _ := claudeStreamUsageNode(line)
	var value translatorcommon.ClaudeUsage
	valid := value.Merge(node)
	return claudeUsageDetail(value), valid
}
