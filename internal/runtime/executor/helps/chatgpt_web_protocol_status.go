package helps

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

func chatGPTWebImageConversationState(root map[string]any) (bool, string) {
	if failed, message := chatGPTWebImageMessageFailure(root); failed {
		return true, message
	}
	hasCompletionMarker := false
	hasTerminalStatus := false
	failureStatus := ""
	var visit func(any)
	visit = func(value any) {
		switch typed := value.(type) {
		case map[string]any:
			switch chatGPTWebImageGhostriderStatus(typed) {
			case "cancelled", "canceled":
				failureStatus = chatGPTWebPreferredImageStatus(failureStatus, "cancelled")
			case "final":
				hasCompletionMarker = true
				hasTerminalStatus = true
			}
			for key, item := range typed {
				normalizedKey := strings.ToLower(strings.TrimSpace(key))
				switch normalizedKey {
				case "is_complete", "complete":
					if complete, ok := item.(bool); ok && complete {
						hasCompletionMarker = true
					}
				case "finish_details":
					if details, ok := item.(map[string]any); ok && len(details) > 0 {
						hasCompletionMarker = true
					}
				case "status", "state", "type":
					status := strings.ToLower(strings.TrimSpace(stringFromAny(item)))
					if chatGPTWebFailureMessageStatus(status) {
						failureStatus = chatGPTWebPreferredImageStatus(failureStatus, status)
					}
					if chatGPTWebTerminalMessageStatus(status) {
						hasTerminalStatus = true
					}
				}
				switch item.(type) {
				case map[string]any, []any:
					visit(item)
				}
			}
		case []any:
			for _, item := range typed {
				visit(item)
			}
		}
	}
	visit(root)
	if failureStatus != "" {
		return true, failureStatus
	}
	if terminal, _ := chatGPTWebImageTerminalTextReply(root); terminal {
		return true, ""
	}
	return hasCompletionMarker && hasTerminalStatus, ""
}

func chatGPTWebPreferredImageStatus(current, incoming string) string {
	current = strings.ToLower(strings.TrimSpace(current))
	incoming = strings.ToLower(strings.TrimSpace(incoming))
	if current == "" {
		return incoming
	}
	if incoming == "" {
		return current
	}
	currentRank := chatGPTWebImageStatusRank(current)
	incomingRank := chatGPTWebImageStatusRank(incoming)
	if incomingRank > currentRank || (incomingRank == currentRank && incoming < current) {
		return incoming
	}
	return current
}

func chatGPTWebImageStatusRank(value string) int {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "blocked", "content_filter":
		return 5
	case "max_tokens", "max_output_tokens", "length":
		return 4
	case "expired", "interrupted", "incomplete":
		return 3
	case "finished_partial_completion":
		return 2
	default:
		return 1
	}
}

func chatGPTWebImageStreamTerminal(event map[string]any) bool {
	return strings.EqualFold(strings.TrimSpace(stringFromAny(event["type"])), "message_stream_complete")
}

func chatGPTWebImageMessageFailure(message map[string]any) (bool, string) {
	if message == nil {
		return false, ""
	}
	if chatGPTWebImageToolQuotaFailure(message) {
		return true, "image_generation_limit_reached"
	}
	if chatGPTWebImageMessageModeration(message) {
		return true, "content_filter"
	}
	if chatGPTWebImageAssistantTextFailure(message) {
		return true, "content_filter"
	}
	metadata, _ := message["metadata"].(map[string]any)
	isError := message["is_error"] == true || metadata["is_error"] == true ||
		message["blocked"] == true || metadata["blocked"] == true ||
		chatGPTWebTruthy(message["error"]) || chatGPTWebTruthy(metadata["error"])
	if !isError {
		return false, ""
	}
	detail := ""
	for _, value := range []any{message["error"], metadata["error"]} {
		if text := chatGPTWebStructuredFailureText(value); text != "" {
			detail = text
			break
		}
	}
	if detail == "" {
		if content, ok := message["content"].(map[string]any); ok {
			detail = strings.TrimSpace(textFromAny(content["parts"]))
			if detail == "" {
				detail = strings.TrimSpace(stringFromAny(content["text"]))
			}
		}
	}
	if detail == "" {
		for _, value := range []any{message["status"], metadata["status"]} {
			if text := chatGPTWebStructuredFailureText(value); text != "" {
				detail = text
				break
			}
		}
	}
	if detail == "" {
		detail = "image_tool_error"
	}
	return true, detail
}

func chatGPTWebImageToolQuotaFailure(message map[string]any) bool {
	author, _ := message["author"].(map[string]any)
	if !strings.EqualFold(strings.TrimSpace(stringFromAny(author["role"])), "tool") {
		return false
	}
	content, _ := message["content"].(map[string]any)
	return strings.EqualFold(strings.TrimSpace(stringFromAny(content["content_type"])), "system_error") &&
		strings.EqualFold(strings.TrimSpace(stringFromAny(content["name"])), "ChatGPTAgentToolRateLimitException")
}

func chatGPTWebImageStreamMessageFailure(message map[string]any) (bool, string) {
	if failed, detail := chatGPTWebImageMessageFailure(message); failed {
		return true, detail
	}
	if status := chatGPTWebConversationTerminalError(message); status != "" {
		if chatGPTWebImageModerationStatus(status) {
			return true, "content_filter"
		}
		if detail := chatGPTWebImageMessageText(message); detail != "" && !chatGPTWebGenericImageFailure(detail) {
			return true, detail
		}
		return true, status
	}
	return false, ""
}

func chatGPTWebImageMessageModeration(message map[string]any) bool {
	metadata, _ := message["metadata"].(map[string]any)
	for _, source := range []map[string]any{message, metadata} {
		if source == nil {
			continue
		}
		if source["blocked"] == true {
			return true
		}
		for _, key := range []string{"status", "state", "code", "type", "reason", "finish_reason"} {
			if chatGPTWebImageModerationStatus(stringFromAny(source[key])) {
				return true
			}
		}
		for _, key := range []string{"error", "finish_details", "incomplete_details"} {
			if chatGPTWebImageStructuredModeration(source[key], 0) {
				return true
			}
		}
	}
	return false
}

func chatGPTWebImageAssistantTextFailure(message map[string]any) bool {
	author, _ := message["author"].(map[string]any)
	if !strings.EqualFold(strings.TrimSpace(stringFromAny(author["role"])), "assistant") {
		return false
	}
	metadata, _ := message["metadata"].(map[string]any)
	if chatGPTWebTruthy(message["error"]) || chatGPTWebTruthy(metadata["error"]) {
		return false
	}
	explicitFailure := message["is_error"] == true || metadata["is_error"] == true
	return explicitFailure && strings.TrimSpace(chatGPTWebImageMessageText(message)) != ""
}

func chatGPTWebImageStructuredModeration(value any, depth int) bool {
	if depth > 8 {
		return false
	}
	switch typed := value.(type) {
	case map[string]any:
		if typed["blocked"] == true {
			return true
		}
		for key, item := range typed {
			switch strings.ToLower(strings.TrimSpace(key)) {
			case "status", "state", "code", "type", "reason", "finish_reason":
				if chatGPTWebImageModerationStatus(stringFromAny(item)) {
					return true
				}
			}
			switch item.(type) {
			case map[string]any, []any:
				if chatGPTWebImageStructuredModeration(item, depth+1) {
					return true
				}
			}
		}
	case []any:
		for _, item := range typed {
			if chatGPTWebImageStructuredModeration(item, depth+1) {
				return true
			}
		}
	}
	return false
}

func chatGPTWebImageModerationStatus(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "blocked", "content_filter", "moderation_blocked":
		return true
	default:
		return false
	}
}

func chatGPTWebImageMessageText(message map[string]any) string {
	content, _ := message["content"].(map[string]any)
	detail := strings.TrimSpace(textFromAny(content["parts"]))
	if detail == "" {
		detail = strings.TrimSpace(stringFromAny(content["text"]))
	}
	return detail
}

func chatGPTWebImageTerminalTextReply(message map[string]any) (bool, string) {
	if message == nil {
		return false, ""
	}
	author, _ := message["author"].(map[string]any)
	if !strings.EqualFold(strings.TrimSpace(stringFromAny(author["role"])), "assistant") {
		return false, ""
	}
	content, _ := message["content"].(map[string]any)
	contentType := strings.ToLower(strings.TrimSpace(stringFromAny(content["content_type"])))
	if contentType != "" && contentType != "text" && contentType != "code" {
		return false, ""
	}
	metadata, _ := message["metadata"].(map[string]any)
	terminal := message["end_turn"] == true ||
		chatGPTWebTerminalMessageStatus(stringFromAny(message["status"])) ||
		chatGPTWebTerminalMessageStatus(stringFromAny(metadata["status"]))
	if !terminal {
		terminal = chatGPTWebImageCompletionMetadata(metadata)
	}
	if !terminal {
		return false, ""
	}
	text := chatGPTWebImageMessageText(message)
	if chatGPTWebSkippedMainlineControl(text) {
		return false, ""
	}
	return true, text
}

func chatGPTWebSkippedMainlineControl(value string) bool {
	value = strings.TrimSpace(value)
	if value == "" || !strings.Contains(value, "skipped_mainline") {
		return false
	}
	var document map[string]json.RawMessage
	if err := json.Unmarshal([]byte(value), &document); err != nil || len(document) != 1 {
		return false
	}
	raw, ok := document["skipped_mainline"]
	if !ok {
		return false
	}
	var skipped bool
	return json.Unmarshal(raw, &skipped) == nil && skipped
}

func chatGPTWebTerminalMessageStatus(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "complete", "completed", "done", "finished", "finished_successfully",
		"success", "succeeded":
		return true
	default:
		return false
	}
}

func chatGPTWebFailureMessageStatus(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "blocked", "cancelled", "canceled", "error", "failed", "finished_error",
		"finished_with_error", "finished_partial_completion", "content_filter",
		"max_tokens", "max_output_tokens", "length", "expired", "interrupted", "incomplete":
		return true
	default:
		return false
	}
}

func webMessageCanContainGeneratedImage(role string) bool {
	return role == "tool" || role == "assistant"
}

func messageFromWebEvent(event map[string]any) map[string]any {
	value, _ := event["v"].(map[string]any)
	for _, candidate := range []map[string]any{event, value} {
		if candidate == nil {
			continue
		}
		if message, ok := candidate["message"].(map[string]any); ok {
			return message
		}
		if message, ok := candidate["image_gen_message"].(map[string]any); ok {
			return message
		}
		if message, ok := candidate["final_message"].(map[string]any); ok {
			return message
		}
	}
	return nil
}

func webMessageImageContext(message map[string]any) (string, bool) {
	author, _ := message["author"].(map[string]any)
	role := strings.ToLower(strings.TrimSpace(stringFromAny(author["role"])))
	metadata, _ := message["metadata"].(map[string]any)
	imageTool := chatGPTWebImageMetadataActivity(metadata) ||
		strings.EqualFold(strings.TrimSpace(stringFromAny(author["name"])), "image_gen")
	if role == "assistant" {
		recipient := strings.TrimSpace(stringFromAny(message["recipient"]))
		// User-visible replies target "all". Named recipients are tool calls,
		// including image tools whose identifiers are assigned dynamically.
		imageTool = imageTool || (recipient != "" && !strings.EqualFold(recipient, "all"))
	}
	if !imageTool {
		content, _ := message["content"].(map[string]any)
		if role == "assistant" {
			imageTool = chatGPTWebContainsStructuredImageReference(content)
		} else {
			imageTool = chatGPTWebContainsImageReference(content)
		}
	}
	return role, imageTool
}

func chatGPTWebImageMetadataActivity(metadata map[string]any) bool {
	if metadata == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(stringFromAny(metadata["async_task_type"])), "image_gen") {
		return true
	}
	for _, key := range []string{"image_gen_async", "image_gen_multi_stream"} {
		if value, exists := metadata[key]; exists && chatGPTWebTruthy(value) {
			return true
		}
	}
	if strings.TrimSpace(stringFromAny(metadata["image_gen_task_id"])) != "" {
		return true
	}
	switch chatGPTWebImageGhostriderStatus(metadata) {
	case "intermediate", "final", "cancelled", "canceled":
		return true
	default:
		return false
	}
}

func chatGPTWebImageGhostriderStatus(value map[string]any) string {
	if value == nil {
		return ""
	}
	if status := strings.ToLower(strings.TrimSpace(stringFromAny(value["ghostrider_status"]))); status != "" {
		return status
	}
	ghostrider, _ := value["ghostrider"].(map[string]any)
	return strings.ToLower(strings.TrimSpace(stringFromAny(ghostrider["status"])))
}

func appendUniqueString(values *[]string, value string) {
	value = strings.TrimSpace(value)
	if value == "" {
		return
	}
	for _, existing := range *values {
		if existing == value {
			return
		}
	}
	*values = append(*values, value)
}

func nestedString(root map[string]any, keys ...string) string {
	var current any = root
	for _, key := range keys {
		object, ok := current.(map[string]any)
		if !ok {
			return ""
		}
		current = object[key]
	}
	return stringFromAny(current)
}

func textFromAny(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case []any:
		var parts []string
		for _, item := range typed {
			if text := textFromAny(item); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, "")
	case map[string]any:
		if text := stringFromAny(typed["text"]); text != "" {
			return text
		}
		return textFromAny(typed["content"])
	default:
		return ""
	}
}

func stringFromAny(value any) string {
	if value == nil {
		return ""
	}
	if text, ok := value.(string); ok {
		return text
	}
	return fmt.Sprint(value)
}

func numberFromAny(value any) float64 {
	switch typed := value.(type) {
	case float64:
		return typed
	case json.Number:
		number, _ := typed.Float64()
		return number
	default:
		return 0
	}
}

func integerFromAny(value any) (int, bool) {
	switch typed := value.(type) {
	case int:
		return typed, true
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) || typed != math.Trunc(typed) || typed > float64(^uint(0)>>1) || typed < -float64(^uint(0)>>1)-1 {
			return 0, false
		}
		return int(typed), true
	case json.Number:
		parsed, err := strconv.ParseInt(string(typed), 10, strconv.IntSize)
		return int(parsed), err == nil
	default:
		return 0, false
	}
}
