package helps

import (
	"bytes"
	"math"
	"strings"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	geministream "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/stream"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ObserveGeminiUsage accepts frame counters before estimating a missing total.
// Only an explicit terminal total can disprove earlier thought tokens.
func (r *UsageReporter) ObserveGeminiUsage(detail usage.Detail, terminal bool) {
	if r == nil {
		return
	}
	if !terminal || detail.InputTokens <= 0 || detail.OutputTokens <= 0 || detail.TotalTokens != sumUsageTokens(detail.InputTokens, detail.OutputTokens) {
		r.Observe(detail)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.published {
		return
	}
	preserveResponseMetadata(&detail, r.observedDetail)
	media := r.observedDetail.ModalityTokens
	media.Overlay(detail.ModalityTokens)
	detail.ModalityTokens = media
	r.observedDetail = detail
	r.observed = true
}

func parseGeminiFamilyUsageDetail(node gjson.Result) usage.Detail {
	return withGoogleUsageTotal(geminiFrameCounters(node))
}

func withGoogleUsageTotal(detail usage.Detail) usage.Detail {
	if detail.TotalTokens == 0 {
		detail.TotalTokens = sumUsageTokens(detail.InputTokens, detail.OutputTokens)
	}
	return detail
}

func geminiFrameCounters(node gjson.Result) usage.Detail {
	reasoningTokens := firstInteractionsUsageNode(node, "thoughtsTokenCount", "thoughts_token_count").Int()
	detail := usage.Detail{
		ModalityTokens:  geminiModalities(node),
		InputTokens:     sumUsageTokens(firstInteractionsUsageNode(node, "promptTokenCount", "prompt_token_count").Int(), firstInteractionsUsageNode(node, "toolUsePromptTokenCount", "tool_use_prompt_token_count").Int()),
		OutputTokens:    sumUsageTokens(firstInteractionsUsageNode(node, "candidatesTokenCount", "candidates_token_count").Int(), reasoningTokens),
		ReasoningTokens: reasoningTokens,
		TotalTokens:     firstInteractionsUsageNode(node, "totalTokenCount", "total_token_count").Int(),
		CachedTokens:    firstInteractionsUsageNode(node, "cachedContentTokenCount", "cached_content_token_count").Int(),
	}
	detail.ResponseServiceTier = usageString([]byte(node.Raw), 128, "serviceTier", "service_tier", "trafficType")
	return detail
}

// interactionsModalities overlays native modality breakdowns without adding
// them to the inclusive input, output or cached totals.
func interactionsModalities(node gjson.Result) usage.ModalityTokens {
	m := openAIModalities(node)
	if !strings.Contains(node.Raw, "_tokens_by_modality") {
		return m
	}
	var native usage.ModalityTokens
	read := func(key string, text, image, audio **int64) {
		list := node.Get(key)
		if !list.IsArray() {
			return
		}
		list.ForEach(func(_, item gjson.Result) bool {
			n := reportedCount(firstInteractionsUsageNode(item, "tokens", "token_count", "tokenCount"))
			if n == nil {
				return true
			}
			var dst **int64
			switch strings.ToLower(item.Get("modality").Str) {
			case "image":
				dst = image
			case "audio":
				dst = audio
			case "text":
				dst = text
			default:
				return true
			}
			if *dst != nil {
				*n = sumUsageTokens(**dst, *n)
			}
			*dst = n
			return true
		})
	}
	read("input_tokens_by_modality", &native.TextInputTokens, &native.ImageInputTokens, &native.AudioInputTokens)
	read("tool_use_tokens_by_modality", &native.TextInputTokens, &native.ImageInputTokens, &native.AudioInputTokens)
	read("output_tokens_by_modality", &native.TextOutputTokens, &native.ImageOutputTokens, &native.AudioOutputTokens)
	read("cached_tokens_by_modality", &native.CachedTextTokens, &native.CachedImageTokens, &native.CachedAudioTokens)
	m.Overlay(native)
	return m
}

func parseInteractionsUsageDetail(node gjson.Result) usage.Detail {
	cacheReadTokens := firstInteractionsUsageNode(node, "cache_read_tokens", "cacheReadTokens").Int()
	cachedTokens := firstInteractionsUsageNode(node, "cached_tokens", "cachedContentTokenCount", "total_cached_tokens").Int()
	if cachedTokens == 0 {
		cachedTokens = cacheReadTokens
	}
	reasoningTokens := firstInteractionsUsageNode(node, "reasoning_tokens", "thoughtsTokenCount", "total_thought_tokens").Int()
	input, _ := translatorcommon.InteractionsInputTokens(node)
	output, _ := translatorcommon.InteractionsOutputTokens(node)
	return usage.Detail{
		ModalityTokens:      interactionsModalities(node),
		InputTokens:         input,
		OutputTokens:        output,
		ReasoningTokens:     reasoningTokens,
		TotalTokens:         firstInteractionsUsageNode(node, "total_tokens", "totalTokenCount").Int(),
		CachedTokens:        cachedTokens,
		CacheCreationTokens: firstInteractionsUsageNode(node, "cache_creation_tokens", "cacheCreationTokens", "cache_write_tokens", "cacheWriteTokens").Int(),
	}
}

func sumUsageTokens(values ...int64) int64 {
	var total int64
	for _, value := range values {
		if value <= 0 {
			continue
		}
		if total > math.MaxInt64-value {
			return math.MaxInt64
		}
		total += value
	}
	return total
}

func maxUsageTokens(values ...int64) int64 {
	var maximum int64
	for _, value := range values {
		if value > maximum {
			maximum = value
		}
	}
	return maximum
}

func firstInteractionsUsageNode(root gjson.Result, paths ...string) gjson.Result {
	for _, path := range paths {
		if value := root.Get(path); value.Exists() {
			return value
		}
	}
	return gjson.Result{}
}

func hasUsageDetail(detail usage.Detail) bool {
	return hasNonZeroTokenUsage(detail)
}

// ParseInteractionsUsage extracts usage from native Interactions response envelopes.
func ParseInteractionsUsage(data []byte) usage.Detail {
	node := translatorcommon.InteractionsUsage(gjson.ParseBytes(data))
	return withGoogleUsageTotal(interactionsFrameCounters(data, node))
}

func interactionsFrameCounters(data []byte, node gjson.Result) usage.Detail {
	if !node.Exists() {
		node, _ = geminiUsageNode(data)
	}
	if !node.Exists() {
		return responseMetadata(data, usage.Detail{})
	}
	if firstInteractionsUsageNode(node, "promptTokenCount", "candidatesTokenCount", "prompt_token_count", "candidates_token_count", "thoughts_token_count").Exists() {
		detail := geminiFrameCounters(node)
		return responseMetadata(data, detail)
	}
	detail := parseInteractionsUsageDetail(node)
	return responseMetadata(data, detail)
}

// ParseInteractionsStreamUsage extracts usage from a native Interactions stream event.
func ParseInteractionsStreamUsage(line []byte) (usage.Detail, bool) {
	payload := jsonPayload(line)
	if len(payload) == 0 {
		payload = line
	}
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false
	}
	detail := ParseInteractionsUsage(payload)
	if !hasUsageDetail(detail) && detail.ResponseModel == "" && detail.ResponseServiceTier == "" {
		return usage.Detail{}, false
	}
	return detail, true
}

// ObserveInteractionsStreamUsage merges a validated event before estimating
// its total. Only translated terminal events receive missing native counters.
func (r *UsageReporter) ObserveInteractionsStreamUsage(payload []byte, terminal, translate bool) []byte {
	if r == nil || len(payload) == 0 || payload[0] != '{' {
		return payload
	}
	node, path := translatorcommon.InteractionsUsageWithPath(gjson.ParseBytes(payload))
	frame := interactionsFrameCounters(payload, node)
	if !hasUsageDetail(frame) && frame.ResponseModel == "" && frame.ResponseServiceTier == "" {
		return payload
	}
	r.ObserveGeminiUsage(frame, terminal)
	if !terminal || !translate || !node.Get("total_output_tokens").Exists() {
		return payload
	}
	r.mu.Lock()
	detail := r.observedDetail
	r.mu.Unlock()
	if detail.TotalTokens == 0 {
		return payload
	}
	raw := node.Raw
	if detail.ReasoningTokens > 0 && !firstInteractionsUsageNode(node, "total_thought_tokens", "reasoning_tokens", "thoughtsTokenCount").Exists() {
		raw, _ = sjson.Set(raw, "total_thought_tokens", detail.ReasoningTokens)
	}
	if !firstInteractionsUsageNode(node, "total_tokens", "totalTokenCount").Exists() {
		raw, _ = sjson.Set(raw, "total_tokens", detail.TotalTokens)
	}
	if raw == node.Raw {
		return payload
	}
	out, _ := sjson.SetRawBytes(payload, path, []byte(raw))
	return out
}

// geminiUsageNode returns the source key only for metadata with counters.
func geminiUsageNode(payload []byte) (gjson.Result, string) {
	if !bytes.Contains(payload, []byte("Metadata")) && !bytes.Contains(payload, []byte("_metadata")) && !bytes.Contains(payload, []byte(`\u`)) {
		return gjson.Result{}, ""
	}
	var metadata gjson.Result
	for _, key := range []string{"usageMetadata", "usage_metadata", "cpaUsageMetadata", "cpa_usage_metadata"} {
		if node := gjson.GetBytes(payload, key); node.IsObject() {
			if geministream.HasCounters(node) {
				return node, key
			}
			if !metadata.Exists() {
				metadata = node
			}
		}
	}
	return metadata, ""
}

func ParseGeminiUsage(data []byte) usage.Detail {
	node, _ := geminiUsageNode(data)
	if !node.Exists() {
		return responseMetadata(data, usage.Detail{})
	}
	return responseMetadata(data, parseGeminiFamilyUsageDetail(node))
}

func ParseGeminiStreamUsage(line []byte) (usage.Detail, bool) {
	detail, present, _ := ParseGeminiStreamUsageFrame(line)
	return withGoogleUsageTotal(detail), present
}

// ParseGeminiStreamUsageFrame keeps raw counters without inferring a total.
// Only an unfiltered usage report can complete a split terminal event early.
func ParseGeminiStreamUsageFrame(line []byte) (detail usage.Detail, present, unfiltered bool) {
	payload := jsonPayload(line)
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false, false
	}
	node, key := geminiUsageNode(payload)
	if !node.Exists() {
		return responseMetadata(payload, usage.Detail{}), false, false
	}
	return responseMetadata(payload, geminiFrameCounters(node)), key != "", key == "usageMetadata" || key == "usage_metadata"
}

func ParseAntigravityUsage(data []byte) usage.Detail {
	usageNode := gjson.ParseBytes(data)
	node := usageNode.Get("response.usageMetadata")
	if !node.Exists() {
		node = usageNode.Get("response.usage_metadata")
	}
	if !node.Exists() {
		node = usageNode.Get("usageMetadata")
	}
	if !node.Exists() {
		node = usageNode.Get("usage_metadata")
	}
	if !node.Exists() {
		return responseMetadata(data, usage.Detail{})
	}
	return responseMetadata(data, parseGeminiFamilyUsageDetail(node))
}

func ParseAntigravityStreamUsage(line []byte) (usage.Detail, bool) {
	payload := jsonPayload(line)
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false
	}
	node := gjson.GetBytes(payload, "response.usageMetadata")
	if !node.Exists() {
		node = gjson.GetBytes(payload, "response.usage_metadata")
	}
	if !node.Exists() {
		node = gjson.GetBytes(payload, "usageMetadata")
	}
	if !node.Exists() {
		node = gjson.GetBytes(payload, "usage_metadata")
	}
	if !node.Exists() {
		return responseMetadata(payload, usage.Detail{}), false
	}
	return responseMetadata(payload, parseGeminiFamilyUsageDetail(node)), true
}
