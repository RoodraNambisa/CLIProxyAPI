package responses

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"unsafe"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const codexResponsesIncludeRaw = `["reasoning.encrypted_content"]`
const codexResponsesDefaultControlsGrowth = len(`,"stream":true,"store":false,"parallel_tool_calls":true,"include":`) + len(codexResponsesIncludeRaw)
const codexResponsesInputTextPrefix = `[{"type":"message","role":"user","content":[{"type":"input_text","text":`
const codexResponsesInputTextSuffix = `}]}]`

func ConvertOpenAIResponsesRequestToCodex(_ string, inputRawJSON []byte, _ bool) []byte {
	if !gjson.ValidBytes(inputRawJSON) {
		// Keep malformed payloads unchanged in an independent buffer.
		return bytes.Clone(inputRawJSON)
	}

	if output, ok := convertOpenAIResponsesRequestToCodexFastPath(inputRawJSON); ok {
		return output
	}

	return normalizeCodexBuiltinTools(convertOpenAIResponsesRequestToCodexFallback(bytes.Clone(inputRawJSON)))
}

func convertOpenAIResponsesRequestToCodexFastPath(inputRawJSON []byte) ([]byte, bool) {
	// Parsed views stay within this conversion. The output builder copies all
	// retained fields, so no reference to mutable input escapes to the caller.
	root := gjson.Parse(unsafe.String(unsafe.SliceData(inputRawJSON), len(inputRawJSON)))
	if !root.IsObject() {
		return nil, false
	}

	output := make([]byte, 0, len(inputRawJSON)+codexResponsesDefaultControlsGrowth+len(codexResponsesInputTextPrefix)+len(codexResponsesInputTextSuffix))
	output = append(output, '{')
	wroteField := false
	hasStream := false
	hasStore := false
	hasParallelToolCalls := false
	hasInclude := false
	var limit gjson.Result
	limitRank := 0
	var firstInput gjson.Result
	hasInput := false
	var additionalInputs []gjson.Result

	root.ForEach(func(key, value gjson.Result) bool {
		field := key.String()
		switch field {
		case "max_output_tokens", "max_completion_tokens", "max_tokens":
			rank := 1
			if field == "max_output_tokens" {
				rank = 3
			} else if field == "max_completion_tokens" {
				rank = 2
			}
			if rank > limitRank && (value.Type == gjson.Number || rank == 3 && value.Type != gjson.Null) {
				limit = value
				limitRank = rank
			}
			return true
		case "temperature", "top_p", "truncation", "context_management", "prompt_cache_options", "user":
			return true
		case "input":
			// Emit request controls before large history so later protocol
			// lookups do not repeatedly scan it. Keep duplicate input order.
			if hasInput {
				additionalInputs = append(additionalInputs, value)
			} else {
				firstInput, hasInput = value, true
			}
			return true
		case "stream":
			hasStream = true
			output = appendJSONObjectFieldName(output, field, &wroteField)
			output = append(output, "true"...)
			return true
		case "store":
			hasStore = true
			output = appendJSONObjectFieldName(output, field, &wroteField)
			output = append(output, "false"...)
			return true
		case "parallel_tool_calls":
			hasParallelToolCalls = true
			output = appendJSONObjectFieldName(output, field, &wroteField)
			output = append(output, value.Raw...)
			return true
		case "include":
			hasInclude = true
			output = appendJSONObjectFieldName(output, field, &wroteField)
			output = appendCodexResponsesInclude(output, value)
			return true
		case "tools":
			output = appendJSONObjectFieldName(output, field, &wroteField)
			output = appendNormalizedCodexFastPathTools(output, value.Raw)
			return true
		case "tool_choice":
			output = appendJSONObjectFieldName(output, field, &wroteField)
			output = appendNormalizedCodexFastPathToolChoice(output, value.Raw)
			return true
		default:
			output = appendJSONObjectFieldName(output, field, &wroteField)
			output = append(output, value.Raw...)
			return true
		}
	})

	if limitRank != 0 {
		output = appendJSONObjectFieldName(output, "max_output_tokens", &wroteField)
		output = append(output, limit.Raw...)
	}
	if !hasStream {
		output = appendJSONObjectFieldName(output, "stream", &wroteField)
		output = append(output, "true"...)
	}
	if !hasStore {
		output = appendJSONObjectFieldName(output, "store", &wroteField)
		output = append(output, "false"...)
	}
	if !hasParallelToolCalls {
		output = appendJSONObjectFieldName(output, "parallel_tool_calls", &wroteField)
		output = append(output, "true"...)
	}
	if !hasInclude {
		output = appendJSONObjectFieldName(output, "include", &wroteField)
		output = append(output, codexResponsesIncludeRaw...)
	}
	appendInput := func(value gjson.Result) bool {
		output = appendJSONObjectFieldName(output, "input", &wroteField)
		var ok bool
		output, ok = appendNormalizedOpenAIResponsesInput(output, value)
		return ok
	}
	if hasInput && !appendInput(firstInput) {
		return nil, false
	}
	for _, value := range additionalInputs {
		if !appendInput(value) {
			return nil, false
		}
	}

	output = append(output, '}')
	return output, true
}

func appendCodexResponsesInclude(dst []byte, include gjson.Result) []byte {
	if !include.Exists() {
		return append(dst, codexResponsesIncludeRaw...)
	}
	if !include.IsArray() {
		// Leave invalid types visible to upstream validation.
		return append(dst, include.Raw...)
	}
	hasReasoning, hasItems := false, false
	include.ForEach(func(_, value gjson.Result) bool {
		hasItems = true
		hasReasoning = value.Type == gjson.String && value.String() == "reasoning.encrypted_content"
		return !hasReasoning
	})
	if hasReasoning {
		return append(dst, include.Raw...)
	}
	// Retain all client include items, including output replay and future fields.
	dst = append(dst, include.Raw[:len(include.Raw)-1]...)
	if hasItems {
		dst = append(dst, ',')
	}
	return append(dst, `"reasoning.encrypted_content"]`...)
}

func appendJSONObjectFieldName(dst []byte, field string, wroteField *bool) []byte {
	if *wroteField {
		dst = append(dst, ',')
	} else {
		*wroteField = true
	}
	dst = strconv.AppendQuote(dst, field)
	dst = append(dst, ':')
	return dst
}

// Reject only items that cannot need a rewrite. Unicode escapes can hide
// ASCII tokens, so leave them and all matches to the original field lookups.
func mayNormalizeResponsesInputItem(raw string) bool {
	if strings.Contains(raw, `\u`) {
		return true
	}
	// Short messages and quoted tool output often have densely packed quotes.
	if len(raw) < 256 || strings.Contains(raw, `\"`) {
		return strings.Contains(raw, "system") ||
			strings.Contains(raw, "function_call") ||
			strings.Contains(raw, "prompt_cache_breakpoint")
	}

	// Skip long text and image data once by looking for opening quotes.
	for {
		i := strings.IndexByte(raw, '"')
		if i < 0 {
			return false
		}
		raw = raw[i+1:]
		if strings.HasPrefix(raw, `system"`) ||
			strings.HasPrefix(raw, `function_call"`) ||
			strings.HasPrefix(raw, `prompt_cache_breakpoint"`) {
			return true
		}
	}
}

func appendNormalizedOpenAIResponsesInput(dst []byte, input gjson.Result) ([]byte, bool) {
	switch input.Type {
	case gjson.String:
		dst = append(dst, codexResponsesInputTextPrefix...)
		dst = append(dst, input.Raw...)
		dst = append(dst, codexResponsesInputTextSuffix...)
		return dst, true
	case gjson.JSON:
		if !input.IsArray() {
			dst = append(dst, input.Raw...)
			return dst, true
		}

		needsNormalization := false
		input.ForEach(func(_, item gjson.Result) bool {
			if !item.IsObject() || !mayNormalizeResponsesInputItem(item.Raw) {
				return true
			}
			role := item.Get("role")
			if role.Type == gjson.String && role.String() == "system" || blankFunctionArguments(item) {
				needsNormalization = true
				return false
			}
			content := item.Get("content")
			if content.IsArray() && strings.Contains(content.Raw, `"prompt_cache_breakpoint"`) {
				needsNormalization = true
				return false
			}
			return true
		})
		if !needsNormalization {
			dst = append(dst, input.Raw...)
			return dst, true
		}

		dst = append(dst, '[')
		wroteItem := false
		ok := true
		input.ForEach(func(_, item gjson.Result) bool {
			if wroteItem {
				dst = append(dst, ',')
			} else {
				wroteItem = true
			}
			var itemOK bool
			dst, itemOK = appendNormalizedOpenAIResponsesInputItem(dst, item)
			if !itemOK {
				ok = false
				return false
			}
			return true
		})
		if !ok {
			return nil, false
		}
		dst = append(dst, ']')
		return dst, true
	default:
		dst = append(dst, input.Raw...)
		return dst, true
	}
}

func blankFunctionArguments(item gjson.Result) bool {
	if item.Get("type").Str != "function_call" {
		return false
	}
	args := item.Get("arguments")
	return args.Type == gjson.String && strings.TrimSpace(args.Str) == ""
}

func appendNormalizedOpenAIResponsesInputItem(dst []byte, item gjson.Result) ([]byte, bool) {
	if !item.IsObject() || !mayNormalizeResponsesInputItem(item.Raw) {
		dst = append(dst, item.Raw...)
		return dst, true
	}

	role := item.Get("role")
	isSystemRole := role.Type == gjson.String && role.String() == "system"
	content := item.Get("content")
	stripContentCacheBreakpoints := content.IsArray() && strings.Contains(content.Raw, `"prompt_cache_breakpoint"`)
	blankArgs := blankFunctionArguments(item)
	if !isSystemRole && !stripContentCacheBreakpoints && !blankArgs {
		dst = append(dst, item.Raw...)
		return dst, true
	}

	dst = append(dst, '{')
	wroteField := false
	item.ForEach(func(key, value gjson.Result) bool {
		field := key.String()
		dst = appendJSONObjectFieldName(dst, field, &wroteField)
		if field == "arguments" && blankArgs {
			dst = append(dst, `"{}"`...)
			return true
		}
		if field == "role" && isSystemRole {
			dst = strconv.AppendQuote(dst, "developer")
			return true
		}
		if field == "content" && stripContentCacheBreakpoints {
			dst = appendCodexResponsesContentWithoutCacheBreakpoints(dst, value)
			return true
		}
		dst = append(dst, value.Raw...)
		return true
	})
	dst = append(dst, '}')
	return dst, true
}

func appendCodexResponsesContentWithoutCacheBreakpoints(dst []byte, content gjson.Result) []byte {
	if !content.IsArray() {
		return append(dst, content.Raw...)
	}
	dst = append(dst, '[')
	wrotePart := false
	content.ForEach(func(_, part gjson.Result) bool {
		if wrotePart {
			dst = append(dst, ',')
		} else {
			wrotePart = true
		}
		if !part.IsObject() || !part.Get("prompt_cache_breakpoint").Exists() {
			dst = append(dst, part.Raw...)
			return true
		}

		dst = append(dst, '{')
		wroteField := false
		part.ForEach(func(key, value gjson.Result) bool {
			if key.String() == "prompt_cache_breakpoint" {
				return true
			}
			dst = appendJSONObjectFieldName(dst, key.String(), &wroteField)
			dst = append(dst, value.Raw...)
			return true
		})
		dst = append(dst, '}')
		return true
	})
	dst = append(dst, ']')
	return dst
}

func appendNormalizedCodexFastPathTools(dst []byte, raw string) []byte {
	if !strings.Contains(raw, "web_search_preview") {
		return append(dst, raw...)
	}

	result := []byte(raw)
	tools := gjson.Parse(raw)
	if !tools.IsArray() {
		return append(dst, raw...)
	}
	toolArray := tools.Array()
	for i := 0; i < len(toolArray); i++ {
		typePath := fmt.Sprintf("%d.type", i)
		if normalized := normalizeCodexBuiltinToolType(gjson.GetBytes(result, typePath).String()); normalized != "" {
			if updated, err := sjson.SetBytes(result, typePath, normalized); err == nil {
				result = updated
			}
		}
	}
	return append(dst, result...)
}

func appendNormalizedCodexFastPathToolChoice(dst []byte, raw string) []byte {
	if !strings.Contains(raw, "web_search_preview") {
		return append(dst, raw...)
	}

	result := []byte(raw)
	if normalized := normalizeCodexBuiltinToolType(gjson.GetBytes(result, "type").String()); normalized != "" {
		if updated, err := sjson.SetBytes(result, "type", normalized); err == nil {
			result = updated
		}
	}
	toolChoiceTools := gjson.GetBytes(result, "tools")
	if toolChoiceTools.IsArray() {
		toolArray := toolChoiceTools.Array()
		for i := 0; i < len(toolArray); i++ {
			typePath := fmt.Sprintf("tools.%d.type", i)
			if normalized := normalizeCodexBuiltinToolType(gjson.GetBytes(result, typePath).String()); normalized != "" {
				if updated, err := sjson.SetBytes(result, typePath, normalized); err == nil {
					result = updated
				}
			}
		}
	}
	return append(dst, result...)
}

// normalizeCodexBuiltinTools rewrites preview built-in tool variants to the
// stable names expected by the current Codex upstream.
func normalizeCodexBuiltinTools(rawJSON []byte) []byte {
	if !bytes.Contains(rawJSON, []byte("web_search_preview")) {
		return rawJSON
	}

	result := rawJSON

	tools := gjson.GetBytes(result, "tools")
	if tools.IsArray() {
		toolArray := tools.Array()
		for i := 0; i < len(toolArray); i++ {
			typePath := fmt.Sprintf("tools.%d.type", i)
			if normalized := normalizeCodexBuiltinToolType(gjson.GetBytes(result, typePath).String()); normalized != "" {
				if updated, err := sjson.SetBytes(result, typePath, normalized); err == nil {
					result = updated
				}
			}
		}
	}

	if normalized := normalizeCodexBuiltinToolType(gjson.GetBytes(result, "tool_choice.type").String()); normalized != "" {
		if updated, err := sjson.SetBytes(result, "tool_choice.type", normalized); err == nil {
			result = updated
		}
	}

	toolChoiceTools := gjson.GetBytes(result, "tool_choice.tools")
	if toolChoiceTools.IsArray() {
		toolArray := toolChoiceTools.Array()
		for i := 0; i < len(toolArray); i++ {
			typePath := fmt.Sprintf("tool_choice.tools.%d.type", i)
			if normalized := normalizeCodexBuiltinToolType(gjson.GetBytes(result, typePath).String()); normalized != "" {
				if updated, err := sjson.SetBytes(result, typePath, normalized); err == nil {
					result = updated
				}
			}
		}
	}

	return result
}

func normalizeCodexBuiltinToolType(toolType string) string {
	switch toolType {
	case "web_search_preview", "web_search_preview_2025_03_11":
		return "web_search"
	default:
		return ""
	}
}

func convertOpenAIResponsesRequestToCodexFallback(inputRawJSON []byte) []byte {
	output := inputRawJSON
	var err error
	if output, err = normalizeOpenAIResponsesInputForCodexFallback(output); err != nil {
		return inputRawJSON
	}
	if output, err = sjson.SetBytes(output, "stream", true); err != nil {
		return inputRawJSON
	}
	if output, err = sjson.SetBytes(output, "store", false); err != nil {
		return inputRawJSON
	}
	if !gjson.GetBytes(output, "parallel_tool_calls").Exists() {
		if output, err = sjson.SetBytes(output, "parallel_tool_calls", true); err != nil {
			return inputRawJSON
		}
	}
	include := appendCodexResponsesInclude(nil, gjson.GetBytes(output, "include"))
	if output, err = sjson.SetRawBytes(output, "include", include); err != nil {
		return inputRawJSON
	}

	if value := gjson.GetBytes(output, "max_output_tokens"); value.Type == gjson.Null {
		for _, key := range []string{"max_completion_tokens", "max_tokens"} {
			if alias := gjson.GetBytes(output, key); alias.Type == gjson.Number {
				output, err = sjson.SetRawBytes(output, "max_output_tokens", []byte(alias.Raw))
				if err != nil {
					return inputRawJSON
				}
				break
			}
		}
	}
	// Codex Responses rejects these OpenAI Responses fields.
	for _, path := range []string{
		"max_tokens",
		"max_completion_tokens",
		"temperature",
		"top_p",
		"truncation",
		"context_management",
		"prompt_cache_options",
		"user",
	} {
		if output, err = sjson.DeleteBytes(output, path); err != nil {
			return inputRawJSON
		}
	}

	return output
}

func normalizeOpenAIResponsesInputForCodexFallback(inputRawJSON []byte) ([]byte, error) {
	input := gjson.GetBytes(inputRawJSON, "input")
	switch input.Type {
	case gjson.String, gjson.JSON:
		if input.Type == gjson.JSON && !input.IsArray() {
			return inputRawJSON, nil
		}
		replacement, ok := appendNormalizedOpenAIResponsesInput(nil, input)
		if !ok {
			return nil, fmt.Errorf("normalize Codex Responses input")
		}
		if bytes.Equal(replacement, []byte(input.Raw)) {
			return inputRawJSON, nil
		}
		return sjson.SetRawBytes(inputRawJSON, "input", replacement)
	default:
		return inputRawJSON, nil
	}
}
