package openai

import (
	"bytes"
	"encoding/json"

	"github.com/tidwall/gjson"
)

func imageUsageFromResponseResult(resp gjson.Result) json.RawMessage {
	if usage := imageUsageFromToolUsageResult(resp.Get("tool_usage")); len(bytes.TrimSpace(usage)) > 0 && string(bytes.TrimSpace(usage)) != "null" {
		return usage
	}
	if usage := imageUsageFromOutputResult(resp.Get("output")); len(bytes.TrimSpace(usage)) > 0 && string(bytes.TrimSpace(usage)) != "null" {
		return usage
	}
	return imageRawMessageFromResult(resp.Get("usage"))
}

func imageUsageFromToolUsageResult(toolUsage gjson.Result) json.RawMessage {
	for _, key := range []string{"image_gen", "image_generation"} {
		if usage := imageRawMessageFromResult(toolUsage.Get(key)); len(bytes.TrimSpace(usage)) > 0 && string(bytes.TrimSpace(usage)) != "null" {
			return usage
		}
	}
	return nil
}

func imageUsageFromOutputResult(output gjson.Result) json.RawMessage {
	if !output.IsArray() {
		return nil
	}
	var combined json.RawMessage
	for _, item := range output.Array() {
		if item.Get("type").String() != "image_generation_call" {
			continue
		}
		combined = mergeImageUsage(combined, imageUsageRawFromOutputItemResult(item))
	}
	return combined
}

func imageUsageRawFromOutputItemResult(item gjson.Result) json.RawMessage {
	if usage := imageRawMessageFromResult(item.Get("usage")); len(bytes.TrimSpace(usage)) > 0 && string(bytes.TrimSpace(usage)) != "null" {
		return usage
	}
	fields := map[string]json.RawMessage{}
	setRawUsageField(fields, "input_tokens", imageRawMessageFromResult(item.Get("input_tokens")))
	setRawUsageField(fields, "output_tokens", imageRawMessageFromResult(item.Get("output_tokens")))
	setRawUsageField(fields, "total_tokens", imageRawMessageFromResult(item.Get("total_tokens")))
	setRawUsageField(fields, "input_tokens_details", imageRawMessageFromResult(item.Get("input_tokens_details")))
	setRawUsageField(fields, "output_tokens_details", imageRawMessageFromResult(item.Get("output_tokens_details")))
	if len(fields) == 0 {
		return nil
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return nil
	}
	return data
}

func imageUsageFromToolUsage(toolUsage map[string]json.RawMessage) json.RawMessage {
	for _, key := range []string{"image_gen", "image_generation"} {
		if usage := toolUsage[key]; len(bytes.TrimSpace(usage)) > 0 && string(bytes.TrimSpace(usage)) != "null" {
			return usage
		}
	}
	return nil
}

func imageUsageFromOutput(items []imageOutputItem) json.RawMessage {
	var combined json.RawMessage
	for i := range items {
		if items[i].Type != "image_generation_call" {
			continue
		}
		combined = mergeImageUsage(combined, imageUsageRawFromOutputItem(items[i]))
	}
	return combined
}

func imageUsageRawFromOutputItem(item imageOutputItem) json.RawMessage {
	if len(bytes.TrimSpace(item.Usage)) > 0 && string(bytes.TrimSpace(item.Usage)) != "null" {
		return item.Usage
	}
	fields := map[string]json.RawMessage{}
	setRawUsageField(fields, "input_tokens", item.InputTokens)
	setRawUsageField(fields, "output_tokens", item.OutputTokens)
	setRawUsageField(fields, "total_tokens", item.TotalTokens)
	setRawUsageField(fields, "input_tokens_details", item.InputTokensDetails)
	setRawUsageField(fields, "output_tokens_details", item.OutputTokensDetails)
	if len(fields) == 0 {
		return nil
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return nil
	}
	return data
}

func setRawUsageField(dst map[string]json.RawMessage, key string, value json.RawMessage) {
	if len(bytes.TrimSpace(value)) == 0 || string(bytes.TrimSpace(value)) == "null" {
		return
	}
	dst[key] = value
}

func mergeImageUsage(current, next json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(next)) == 0 || string(bytes.TrimSpace(next)) == "null" {
		return current
	}
	if len(bytes.TrimSpace(current)) == 0 || string(bytes.TrimSpace(current)) == "null" {
		return next
	}
	var currentMap map[string]any
	var nextMap map[string]any
	if err := json.Unmarshal(current, &currentMap); err != nil {
		return next
	}
	if err := json.Unmarshal(next, &nextMap); err != nil {
		return current
	}
	merged := mergeImageUsageMaps(currentMap, nextMap)
	data, err := json.Marshal(merged)
	if err != nil {
		return current
	}
	return data
}

func mergeImageUsageForNAggregation(current, next json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(next)) == 0 || string(bytes.TrimSpace(next)) == "null" {
		return current
	}
	if len(bytes.TrimSpace(current)) == 0 || string(bytes.TrimSpace(current)) == "null" {
		return next
	}
	var currentMap map[string]any
	var nextMap map[string]any
	if err := json.Unmarshal(current, &currentMap); err != nil {
		return next
	}
	if err := json.Unmarshal(next, &nextMap); err != nil {
		return current
	}
	merged := mergeImageUsageMapsForNAggregation(currentMap, nextMap)
	recomputeImageUsageTotal(merged)
	data, err := json.Marshal(merged)
	if err != nil {
		return current
	}
	return data
}

func mergeImageUsageMapsForNAggregation(current, next map[string]any) map[string]any {
	out := make(map[string]any, len(current)+len(next))
	for key, value := range current {
		out[key] = value
	}
	for key, value := range next {
		switch key {
		case "output_tokens":
			if existing, ok := out[key]; ok {
				out[key] = mergeImageUsageValue(existing, value)
			} else {
				out[key] = value
			}
		case "output_tokens_details":
			if existing, ok := out[key]; ok {
				out[key] = mergeImageOutputTokenDetails(existing, value)
			} else {
				out[key] = value
			}
		case "input_tokens", "input_tokens_details":
			if _, ok := out[key]; !ok {
				out[key] = value
			}
		case "total_tokens":
			if _, ok := out[key]; !ok {
				out[key] = value
			}
		default:
			if _, ok := out[key]; !ok {
				out[key] = value
			}
		}
	}
	return out
}

func mergeImageOutputTokenDetails(current, next any) any {
	currentMap, currentOK := current.(map[string]any)
	nextMap, nextOK := next.(map[string]any)
	if !currentOK || !nextOK {
		return current
	}
	out := make(map[string]any, len(currentMap)+len(nextMap))
	for key, value := range currentMap {
		out[key] = value
	}
	for _, key := range []string{"text_tokens", "image_tokens"} {
		nextValue, exists := nextMap[key]
		if !exists {
			continue
		}
		if currentValue, ok := out[key]; ok {
			out[key] = mergeImageUsageValue(currentValue, nextValue)
		} else {
			out[key] = nextValue
		}
	}
	for key, value := range nextMap {
		if _, exists := out[key]; !exists {
			out[key] = value
		}
	}
	return out
}

func recomputeImageUsageTotal(usage map[string]any) {
	input, inputOK := usageNumber(usage["input_tokens"])
	output, outputOK := usageNumber(usage["output_tokens"])
	if !inputOK || !outputOK {
		return
	}
	usage["total_tokens"] = input + output
}

func omitInputImageUsage(raw json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return raw
	}
	var usage map[string]any
	if err := json.Unmarshal(raw, &usage); err != nil {
		return raw
	}
	delete(usage, "input_tokens")
	delete(usage, "input_tokens_details")
	if output, ok := usageNumber(usage["output_tokens"]); ok {
		usage["total_tokens"] = output
	}
	data, err := json.Marshal(usage)
	if err != nil {
		return raw
	}
	return data
}

func usageNumber(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func mergeImageUsageMaps(current, next map[string]any) map[string]any {
	out := make(map[string]any, len(current)+len(next))
	for key, value := range current {
		out[key] = value
	}
	for key, value := range next {
		if existing, ok := out[key]; ok {
			out[key] = mergeImageUsageValue(existing, value)
			continue
		}
		out[key] = value
	}
	return out
}

func mergeImageUsageValue(current, next any) any {
	currentMap, currentMapOK := current.(map[string]any)
	nextMap, nextMapOK := next.(map[string]any)
	if currentMapOK && nextMapOK {
		return mergeImageUsageMaps(currentMap, nextMap)
	}
	currentNumber, currentOK := current.(float64)
	nextNumber, nextOK := next.(float64)
	if currentOK && nextOK {
		return currentNumber + nextNumber
	}
	return next
}
