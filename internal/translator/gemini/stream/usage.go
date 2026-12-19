// Package stream tracks Gemini usage across filtered streaming frames.
package stream

import (
	"bytes"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Usage retains only the latest counters, never an entire media frame.
type Usage struct {
	FinishReason             string
	Metadata                 gjson.Result
	Authoritative            bool
	ModelVersion, ResponseID string
}

// ObserveIdentity keeps the first known response identifiers for usage-only tails.
func (u *Usage) ObserveIdentity(frame []byte) {
	if u.ModelVersion == "" {
		u.ModelVersion = firstString(frame, "modelVersion", "model_version")
	}
	if u.ResponseID == "" {
		u.ResponseID = firstString(frame, "responseId", "response_id")
	}
}

func firstString(frame []byte, keys ...string) string {
	for _, key := range keys {
		if v := gjson.GetBytes(frame, key); v.Type == gjson.String && v.Str != "" {
			return v.Str
		}
	}
	return ""
}

// HasCounters distinguishes a usage report from traffic and tier metadata.
func HasCounters(node gjson.Result) bool {
	if !node.IsObject() {
		return false
	}
	var found bool
	node.ForEach(func(key, v gjson.Result) bool {
		if v.Type == gjson.Number && (strings.HasSuffix(key.Str, "TokenCount") || strings.HasSuffix(key.Str, "token_count")) ||
			v.IsArray() && (strings.HasSuffix(key.Str, "TokensDetails") || strings.HasSuffix(key.Str, "tokens_details")) {
			found = true
		}
		return !found
	})
	return found
}

// Observe returns true when this frame has unfiltered usage. A provisional
// snapshot cannot replace authoritative usage or finish a split terminal event.
func (u *Usage) Observe(frame []byte) bool {
	if u.FinishReason == "" && bytes.Contains(frame, []byte(`"finish`)) {
		reason := strings.TrimSpace(firstString(frame, "candidates.0.finishReason", "candidates.0.finish_reason"))
		if reason != "" && !strings.EqualFold(reason, "FINISH_REASON_UNSPECIFIED") {
			u.FinishReason = reason
		}
	}
	if !bytes.Contains(frame, []byte("Metadata")) && !bytes.Contains(frame, []byte("_metadata")) {
		return false
	}
	for _, key := range []string{"usageMetadata", "usage_metadata", "cpaUsageMetadata", "cpa_usage_metadata"} {
		real := key == "usageMetadata" || key == "usage_metadata"
		if !real && u.Authoritative {
			break
		}
		if value := gjson.GetBytes(frame, key); HasCounters(value) && gjson.Valid(value.Raw) {
			u.Metadata = value
			u.Authoritative = real
			return real
		}
	}
	return false
}

// Counts exposes camel-case counters without rewriting the original metadata.
func (u *Usage) Counts() gjson.Result {
	node := u.Metadata
	if !strings.Contains(node.Raw, "_") {
		return node
	}
	for _, field := range [][2]string{
		{"promptTokenCount", "prompt_token_count"}, {"candidatesTokenCount", "candidates_token_count"},
		{"thoughtsTokenCount", "thoughts_token_count"}, {"totalTokenCount", "total_token_count"},
		{"toolUsePromptTokenCount", "tool_use_prompt_token_count"}, {"cachedContentTokenCount", "cached_content_token_count"},
	} {
		if v := node.Get(field[1]); v.Exists() && !node.Get(field[0]).Exists() {
			raw, _ := sjson.SetRaw(node.Raw, field[0], v.Raw)
			node = gjson.Parse(raw)
		}
	}
	return node
}
