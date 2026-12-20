package helps

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// ChatGPTWebConversationAccumulator turns web conversation full-message and
// patch events into append-only assistant deltas.
type ChatGPTWebConversationAccumulator struct {
	rawText         string
	text            string
	emittedText     string
	historyMessages []string
	historyIDs      map[string]struct{}
	historyIndex    int
	ignoringHistory bool
	terminalError   string
	eventBytes      int
	eventCount      int
}

// NewChatGPTWebConversationAccumulator creates a text accumulator that strips
// assistant history echoed by the web conversation endpoint.
func NewChatGPTWebConversationAccumulator(messages []ChatGPTWebMessage) *ChatGPTWebConversationAccumulator {
	var history []string
	historyIDs := make(map[string]struct{})
	for _, message := range messages {
		if message.Role != "assistant" {
			continue
		}
		if id := strings.TrimSpace(message.ID); id != "" {
			historyIDs[id] = struct{}{}
		}
		var parts []string
		for _, part := range message.Parts {
			if part.Text != "" {
				parts = append(parts, part.Text)
			}
		}
		if text := strings.Join(parts, ""); text != "" {
			history = append(history, text)
		}
	}
	return &ChatGPTWebConversationAccumulator{
		historyMessages: history,
		historyIDs:      historyIDs,
	}
}

// Apply consumes one SSE data payload and returns a new assistant delta.
func (accumulator *ChatGPTWebConversationAccumulator) Apply(payload []byte) (delta string, done bool, err error) {
	trimmed := bytes.TrimSpace(payload)
	if accumulator.eventCount >= chatGPTWebMaxConversationEvents ||
		len(trimmed) > chatGPTWebMaxConversationEventBytes-accumulator.eventBytes {
		return "", false, &ChatGPTWebResponseLimitError{
			Message: "chatgpt web conversation event stream exceeds the response limit",
		}
	}
	accumulator.eventCount++
	accumulator.eventBytes += len(trimmed)
	if bytes.Equal(trimmed, []byte("[DONE]")) {
		if accumulator.terminalError != "" {
			return "", false, errors.New(accumulator.terminalError)
		}
		if strings.TrimSpace(accumulator.text) == "" {
			return "", false, errors.New("chatgpt web conversation completed without assistant text")
		}
		return "", true, nil
	}
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	if errDecode := decoder.Decode(&decoded); errDecode != nil {
		return "", false, fmt.Errorf("decode chatgpt web conversation event: %w", errDecode)
	}
	event, ok := decoded.(map[string]any)
	if !ok {
		return "", false, nil
	}
	if strings.EqualFold(strings.TrimSpace(stringFromAny(event["type"])), "error") || event["error"] != nil {
		return "", false, JSONStreamProtocolError("chatgpt web", trimmed)
	}
	next, messageID, fullMessage := assistantTextFromEvent(event)
	if fullMessage {
		accumulator.ignoringHistory = false
		if _, isHistory := accumulator.historyIDs[messageID]; isHistory && messageID != "" {
			accumulator.ignoringHistory = true
			accumulator.rawText = ""
			return "", false, nil
		}
	}
	if next == "" {
		if accumulator.ignoringHistory {
			return "", false, nil
		}
		next = applyChatGPTWebTextPatch(event, accumulator.rawText)
	}
	if messageID == "" && accumulator.emittedText == "" && accumulator.historyIndex < len(accumulator.historyMessages) &&
		next == accumulator.historyMessages[accumulator.historyIndex] {
		accumulator.historyIndex++
		accumulator.ignoringHistory = true
		accumulator.rawText = ""
		return "", false, nil
	}
	if status := chatGPTWebConversationTerminalError(event); status != "" {
		accumulator.terminalError = "chatgpt web conversation failed with status " + status
		return "", false, errors.New(accumulator.terminalError)
	}
	if len(next) > chatGPTWebMaxConversationTextBytes {
		return "", false, &ChatGPTWebResponseLimitError{
			Message: "chatgpt web conversation text exceeds the response limit",
		}
	}
	accumulator.rawText = next
	next = CleanChatGPTWebText(next)
	if next == accumulator.text {
		return "", false, nil
	}
	if !strings.HasPrefix(next, accumulator.emittedText) {
		return "", false, errors.New("chatgpt web rewrote already emitted assistant text")
	}
	delta = strings.TrimPrefix(next, accumulator.emittedText)
	accumulator.text = next
	accumulator.emittedText = next
	return delta, false, nil
}

func chatGPTWebConversationTerminalError(event map[string]any) string {
	var status string
	var visit func(any)
	visit = func(value any) {
		switch typed := value.(type) {
		case map[string]any:
			if finish, ok := typed["finish_details"].(map[string]any); ok {
				candidate := strings.ToLower(strings.TrimSpace(stringFromAny(finish["type"])))
				if chatGPTWebConversationStatusFailed(candidate) {
					status = chatGPTWebPreferredImageStatus(status, candidate)
				}
			}
			if candidate := strings.ToLower(strings.TrimSpace(stringFromAny(typed["status"]))); chatGPTWebConversationStatusFailed(candidate) {
				status = chatGPTWebPreferredImageStatus(status, candidate)
			}
			for _, item := range typed {
				visit(item)
			}
		case []any:
			for _, item := range typed {
				visit(item)
			}
		}
	}
	visit(event)
	return status
}

func chatGPTWebConversationStatusFailed(status string) bool {
	status = strings.ToLower(strings.TrimSpace(status))
	return strings.Contains(status, "fail") ||
		strings.Contains(status, "error") ||
		strings.Contains(status, "cancel") ||
		strings.Contains(status, "blocked") ||
		strings.Contains(status, "partial") ||
		strings.Contains(status, "incomplete") ||
		strings.Contains(status, "max_token") ||
		strings.Contains(status, "max_output_token") ||
		strings.Contains(status, "content_filter") ||
		status == "length" ||
		status == "interrupted" ||
		status == "expired"
}

// Text returns the current normalized assistant response.
func (accumulator *ChatGPTWebConversationAccumulator) Text() string {
	if accumulator == nil {
		return ""
	}
	return accumulator.text
}

func assistantTextFromEvent(event map[string]any) (text, messageID string, found bool) {
	for _, candidate := range []any{event, event["v"]} {
		object, ok := candidate.(map[string]any)
		if !ok {
			continue
		}
		message, ok := object["message"].(map[string]any)
		if !ok {
			continue
		}
		author, _ := message["author"].(map[string]any)
		if !strings.EqualFold(stringFromAny(author["role"]), "assistant") {
			continue
		}
		messageID = strings.TrimSpace(stringFromAny(message["id"]))
		if content, okContent := message["content"].(map[string]any); okContent {
			if text := textFromAny(content["parts"]); text != "" {
				return text, messageID, true
			}
			if text := stringFromAny(content["text"]); text != "" {
				return text, messageID, true
			}
		}
		return "", messageID, true
	}
	return "", "", false
}

func applyChatGPTWebTextPatch(event map[string]any, current string) string {
	if path := stringFromAny(event["p"]); path == "/message/content/parts/0" || path == "/message/content/text" {
		return applyChatGPTWebPatchOperation(event, current)
	}
	operations, ok := event["v"].([]any)
	if !ok {
		if value, okString := event["v"].(string); okString && current != "" && event["p"] == nil && event["o"] == nil {
			return current + value
		}
		return current
	}
	text := current
	for _, rawOperation := range operations {
		operation, okOperation := rawOperation.(map[string]any)
		if okOperation {
			text = applyChatGPTWebTextPatch(operation, text)
		}
	}
	return text
}

func applyChatGPTWebPatchOperation(operation map[string]any, current string) string {
	value := stringFromAny(operation["v"])
	switch strings.ToLower(strings.TrimSpace(stringFromAny(operation["o"]))) {
	case "append":
		return current + value
	case "replace":
		return value
	default:
		return current
	}
}

// CleanChatGPTWebText removes complete private annotation spans and withholds
// an incomplete trailing span until a later stream event closes it.
func CleanChatGPTWebText(value string) string {
	const (
		annotationStart = "\ue200"
		annotationEnd   = "\ue201"
	)
	for {
		start := strings.Index(value, annotationStart)
		if start < 0 {
			break
		}
		afterStart := value[start+len(annotationStart):]
		end := strings.Index(afterStart, annotationEnd)
		if end < 0 {
			value = value[:start]
			break
		}
		value = value[:start] + afterStart[end+len(annotationEnd):]
	}
	return strings.ReplaceAll(value, annotationEnd, "")
}
