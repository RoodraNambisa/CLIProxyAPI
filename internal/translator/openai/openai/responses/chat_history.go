package responses

import (
	"strings"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// responsesChatHistory orders tool batches with intervening input. An
// assistant may absorb calls only while it is still the latest message.
// Media belongs to the first eligible user turn after the entire batch.
type responsesChatHistory struct {
	messages                       [][]byte
	pendingCalls, deferredMessages [][]byte
	firstDeferredTextUser          bool
	relay                          responsesToolRelay
	awaitingOutputs                map[string]bool
	mergeableIndex                 int
	pendingReasoning               string
	reasoningEffort                gjson.Result
}

func (h *responsesChatHistory) convert(input gjson.Result) {
	h.awaitingOutputs = make(map[string]bool)
	h.mergeableIndex = -1
	input.ForEach(func(_, item gjson.Result) bool {
		itemType := item.Get("type").String()
		if itemType == "" && item.Get("role").String() != "" {
			itemType = "message"
		}

		switch itemType {
		case "configuration_update":
			if effort := item.Get("reasoning.effort"); strings.TrimSpace(effort.Str) != "" {
				h.reasoningEffort = effort
			}
			h.mergeableIndex = -1
		case "message", "":
			h.takeMessage(item)
		case "reasoning":
			h.pendingReasoning = combineResponsesInputReasoning(h.pendingReasoning, responsesInputReasoningText(item))

		case "function_call", "custom_tool_call":
			h.takeCall(item, itemType)
		case "function_call_output", "custom_tool_call_output":
			h.takeOutput(item)
		default:
			h.mergeableIndex = -1
		}

		return true
	})
	h.flushCalls()
	h.flushReasoning()
	h.flushMessages()
	h.flushRelay()
}

func (h *responsesChatHistory) takeMessage(item gjson.Result) {
	role := item.Get("role").String()
	textUser := role == "user"
	hasText := false
	if role == "developer" {
		role = "user"
	}
	if role != "assistant" {
		h.flushReasoning()
	}
	h.mergeableIndex = -1
	message := []byte(`{"role":"","content":[]}`)
	message, _ = sjson.SetBytes(message, "role", role)

	if content := item.Get("content"); content.Exists() && content.IsArray() {
		var parts [][]byte

		content.ForEach(func(_, contentItem gjson.Result) bool {
			contentType := contentItem.Get("type").String()
			if contentType == "" {
				contentType = "input_text"
			}

			switch contentType {
			case "input_text", "output_text", "text":
				text := contentItem.Get("text")
				textUser = textUser && text.Type == gjson.String
				hasText = hasText || strings.TrimSpace(text.Str) != ""
				parts = append(parts, responsesChatTextPart(text.String()))
			case "input_file", "file":
				textUser = false
				if file := responsesChatFilePart(contentItem); file != nil {
					parts = append(parts, file)
				}
			case "input_image":
				textUser = false
				imageURL := contentItem.Get("image_url").String()
				contentPart := []byte(`{"type":"image_url","image_url":{"url":""}}`)
				contentPart, _ = sjson.SetBytes(contentPart, "image_url.url", imageURL)
				if detail, valid := responsesChatImageDetail(contentItem.Get("detail")); valid && detail != "" {
					contentPart, _ = sjson.SetBytes(contentPart, "image_url.detail", detail)
				}
				parts = append(parts, contentPart)
			default:
				textUser = false
			}
			return true
		})

		message = translatorcommon.SetRawArrayItems(message, "content", parts)
	} else if content.Type == gjson.String {
		hasText = strings.TrimSpace(content.Str) != ""
		message, _ = sjson.SetBytes(message, "content", content.String())
	}

	if role == "assistant" {
		reasoning := combineResponsesInputReasoning(h.pendingReasoning, responsesInputReasoningString(item.Get("reasoning_content")))
		if strings.TrimSpace(reasoning) != "" {
			message, _ = sjson.SetBytes(message, "reasoning_content", reasoning)
		}
		h.pendingReasoning = ""
	}
	index := h.appendRegularMessage(message, textUser && hasText)
	if role == "assistant" && index >= 0 {
		h.mergeableIndex = index
	}
}

func (h *responsesChatHistory) takeCall(item gjson.Result, itemType string) {
	h.pendingReasoning = combineResponsesInputReasoning(h.pendingReasoning, responsesInputReasoningString(item.Get("reasoning_content")))
	toolCall := []byte(`{"id":"","type":"function","function":{"name":"","arguments":""}}`)
	callID := item.Get("call_id").String()
	toolCall, _ = sjson.SetBytes(toolCall, "id", callID)
	toolCall, _ = sjson.SetBytes(toolCall, "function.name", responsesHistoryToolName(item))
	arguments := item.Get("arguments").String()
	if itemType == "custom_tool_call" {
		wrapped, _ := sjson.SetBytes([]byte(`{"input":""}`), "input", item.Get("input").String())
		arguments = string(wrapped)
	}
	toolCall, _ = sjson.SetBytes(toolCall, "function.arguments", arguments)
	h.pendingCalls = append(h.pendingCalls, toolCall)
	if callID != "" {
		h.awaitingOutputs[callID] = true
	}
}

func (h *responsesChatHistory) takeOutput(item gjson.Result) {
	h.flushCalls()
	h.mergeableIndex = -1
	callID := item.Get("call_id").String()
	output := item.Get("output")
	if !h.awaitingOutputs[callID] {
		// Chat tool messages require a matching assistant tool call.
		user := responsesStandaloneToolOutput(output)
		if user != nil {
			h.appendRegularMessage(user, false)
		}
		return
	}
	toolMessage, _ := sjson.SetBytes([]byte(`{"role":"tool","content":""}`), "tool_call_id", callID)
	text, group := responsesToolResult(output, pairedToolOutput)
	toolMessage, _ = sjson.SetBytes(toolMessage, "content", text)
	h.messages = append(h.messages, toolMessage)
	h.relay.toolCount++
	if len(group.parts) > 0 {
		group.callID = callID
		h.relay.groups = append(h.relay.groups, group)
	}
	delete(h.awaitingOutputs, callID)
	if len(h.awaitingOutputs) == 0 {
		h.flushMessages()
	}
}

func (h *responsesChatHistory) flushRelay() {
	if len(h.relay.groups) > 0 {
		h.messages = append(h.messages, h.relay.userMessage(nil))
	}
	h.relay = responsesToolRelay{}
}

func (h *responsesChatHistory) appendMessage(message []byte, textUser bool) int {
	if textUser && len(h.relay.groups) > 0 {
		message = h.relay.userMessage(message)
		h.relay = responsesToolRelay{}
	} else {
		h.flushRelay()
	}
	h.messages = append(h.messages, message)
	return len(h.messages) - 1
}

func (h *responsesChatHistory) flushCalls() {
	if len(h.pendingCalls) == 0 {
		return
	}
	merge := h.mergeableIndex >= 0 && h.mergeableIndex == len(h.messages)-1
	message := []byte(`{"role":"assistant"}`)
	if merge {
		message = h.messages[h.mergeableIndex]
	}
	message, _ = sjson.SetRawBytes(message, "tool_calls", translatorcommon.JoinRawArray(h.pendingCalls))
	if reasoning := combineResponsesInputReasoning(gjson.GetBytes(message, "reasoning_content").String(), h.pendingReasoning); strings.TrimSpace(reasoning) != "" {
		message, _ = sjson.SetBytes(message, "reasoning_content", reasoning)
	}
	if merge {
		h.messages[h.mergeableIndex] = message
	} else {
		h.appendMessage(message, false)
	}
	h.mergeableIndex = -1
	h.pendingReasoning = ""
	h.pendingCalls = nil
}

func (h *responsesChatHistory) flushMessages() {
	if len(h.deferredMessages) > 0 {
		h.appendMessage(h.deferredMessages[0], h.firstDeferredTextUser)
		h.messages = append(h.messages, h.deferredMessages[1:]...)
		h.deferredMessages = nil
	}
}

func (h *responsesChatHistory) appendRegularMessage(message []byte, textUser bool) int {
	if len(h.pendingCalls) > 0 || len(h.awaitingOutputs) > 0 {
		if len(h.deferredMessages) == 0 {
			h.firstDeferredTextUser = textUser
		}
		h.deferredMessages = append(h.deferredMessages, message)
		return -1
	}
	return h.appendMessage(message, textUser)
}

func (h *responsesChatHistory) flushReasoning() {
	if strings.TrimSpace(h.pendingReasoning) == "" {
		return
	}
	if len(h.pendingCalls) > 0 {
		h.flushCalls()
		return
	}
	message, _ := sjson.SetBytes([]byte(`{"role":"assistant","content":""}`), "reasoning_content", h.pendingReasoning)
	h.appendRegularMessage(message, false)
	h.pendingReasoning = ""
}
