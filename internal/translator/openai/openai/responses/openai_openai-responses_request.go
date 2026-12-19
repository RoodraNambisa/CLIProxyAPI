package responses

import (
	"bytes"
	"net/url"
	"strings"
	"unsafe"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ConvertOpenAIResponsesRequestToOpenAIChatCompletions converts OpenAI responses format to OpenAI chat completions format.
// It transforms the OpenAI responses API format (with instructions and input array) into the standard
// OpenAI chat completions format (with messages array and system content).
//
// The conversion handles:
// 1. Model name and streaming configuration
// 2. Instructions to system message conversion
// 3. Input array to messages array transformation
// 4. Tool definitions and tool choice conversion
// 5. Function calls and function results handling
// 6. Generation parameters mapping (max_tokens, reasoning, etc.)
//
// Parameters:
//   - modelName: The name of the model to use for the request
//   - rawJSON: The raw JSON request data in OpenAI responses format
//   - stream: A boolean indicating if the request is for a streaming response
//
// Returns:
//   - []byte: The transformed request data in OpenAI chat completions format
func ConvertOpenAIResponsesRequestToOpenAIChatCompletions(modelName string, inputRawJSON []byte, stream bool) []byte {
	rawJSON := translatorcommon.BridgeResponsesToolSearch(inputRawJSON)
	// Base OpenAI chat completions template with default values
	out := []byte(`{"model":"","messages":[],"stream":false}`)

	// Only the independently encoded Chat body leaves this function.
	root := gjson.Parse(unsafe.String(unsafe.SliceData(rawJSON), len(rawJSON)))
	reasoningEffort := root.Get("reasoning.effort")

	// Set model name
	out, _ = sjson.SetBytes(out, "model", modelName)

	// Set stream configuration
	out, _ = sjson.SetBytes(out, "stream", stream)
	if responseFormat := responsesTextFormatForChat(root.Get("text.format")); len(responseFormat) > 0 {
		out, _ = sjson.SetRawBytes(out, "response_format", responseFormat)
	}

	// Map generation parameters from responses format to chat completions format
	if maxTokens := root.Get("max_output_tokens"); maxTokens.Exists() {
		out, _ = sjson.SetBytes(out, "max_tokens", maxTokens.Int())
	}

	if parallelToolCalls := root.Get("parallel_tool_calls"); parallelToolCalls.Exists() {
		out, _ = sjson.SetBytes(out, "parallel_tool_calls", parallelToolCalls.Bool())
	}

	// Assemble each message independently. Inserting into the encoded history
	// on every iteration would copy an increasingly large prefix.
	var messages [][]byte
	if instructions := root.Get("instructions"); instructions.Exists() {
		systemMessage := []byte(`{"role":"system","content":""}`)
		systemMessage, _ = sjson.SetBytes(systemMessage, "content", instructions.String())
		messages = append(messages, systemMessage)
	}

	// Convert input array to messages
	if input := root.Get("input"); input.Exists() && input.IsArray() {
		var pendingCalls, deferredMessages [][]byte
		var firstDeferredTextUser bool
		var relay responsesToolRelay
		// A relay belongs after the whole tool batch, including outputs that
		// arrive after a user message. Only the first real text turn can absorb it.
		flushRelay := func() {
			if len(relay.groups) > 0 {
				messages = append(messages, relay.userMessage(nil))
			}
			relay = responsesToolRelay{}
		}
		appendMessage := func(message []byte, textUser bool) int {
			if textUser && len(relay.groups) > 0 {
				message = relay.userMessage(message)
				relay = responsesToolRelay{}
			} else {
				flushRelay()
			}
			messages = append(messages, message)
			return len(messages) - 1
		}
		awaitingOutputs := make(map[string]bool)
		mergeableIndex := -1
		pendingReasoning := ""
		flushCalls := func() {
			if len(pendingCalls) == 0 {
				return
			}
			merge := mergeableIndex >= 0 && mergeableIndex == len(messages)-1
			message := []byte(`{"role":"assistant"}`)
			if merge {
				message = messages[mergeableIndex]
			}
			message, _ = sjson.SetRawBytes(message, "tool_calls", joinResponsesRawArray(pendingCalls))
			if reasoning := combineResponsesInputReasoning(gjson.GetBytes(message, "reasoning_content").String(), pendingReasoning); strings.TrimSpace(reasoning) != "" {
				message, _ = sjson.SetBytes(message, "reasoning_content", reasoning)
			}
			if merge {
				messages[mergeableIndex] = message
			} else {
				appendMessage(message, false)
			}
			mergeableIndex = -1
			pendingReasoning = ""
			pendingCalls = nil
		}
		flushMessages := func() {
			if len(deferredMessages) > 0 {
				appendMessage(deferredMessages[0], firstDeferredTextUser)
				messages = append(messages, deferredMessages[1:]...)
				deferredMessages = nil
			}
		}
		appendRegularMessage := func(message []byte, textUser bool) int {
			if len(pendingCalls) > 0 || len(awaitingOutputs) > 0 {
				if len(deferredMessages) == 0 {
					firstDeferredTextUser = textUser
				}
				deferredMessages = append(deferredMessages, message)
				return -1
			}
			return appendMessage(message, textUser)
		}
		flushReasoning := func() {
			if strings.TrimSpace(pendingReasoning) == "" {
				return
			}
			if len(pendingCalls) > 0 {
				flushCalls()
				return
			}
			message, _ := sjson.SetBytes([]byte(`{"role":"assistant","content":""}`), "reasoning_content", pendingReasoning)
			appendRegularMessage(message, false)
			pendingReasoning = ""
		}
		input.ForEach(func(_, item gjson.Result) bool {
			itemType := item.Get("type").String()
			if itemType == "" && item.Get("role").String() != "" {
				itemType = "message"
			}

			switch itemType {
			case "configuration_update":
				if effort := item.Get("reasoning.effort"); strings.TrimSpace(effort.Str) != "" {
					reasoningEffort = effort
				}
				mergeableIndex = -1
			case "message", "":
				// Handle regular message conversion
				role := item.Get("role").String()
				textUser := role == "user"
				hasText := false
				if role == "developer" {
					role = "user"
				}
				if role != "assistant" {
					flushReasoning()
				}
				mergeableIndex = -1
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
					reasoning := combineResponsesInputReasoning(pendingReasoning, responsesInputReasoningString(item.Get("reasoning_content")))
					if strings.TrimSpace(reasoning) != "" {
						message, _ = sjson.SetBytes(message, "reasoning_content", reasoning)
					}
					pendingReasoning = ""
				}
				index := appendRegularMessage(message, textUser && hasText)
				if role == "assistant" && index >= 0 {
					mergeableIndex = index
				}

			case "reasoning":
				pendingReasoning = combineResponsesInputReasoning(pendingReasoning, responsesInputReasoningText(item))

			case "function_call", "custom_tool_call":
				pendingReasoning = combineResponsesInputReasoning(pendingReasoning, responsesInputReasoningString(item.Get("reasoning_content")))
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
				pendingCalls = append(pendingCalls, toolCall)
				if callID != "" {
					awaitingOutputs[callID] = true
				}

			case "function_call_output", "custom_tool_call_output":
				flushCalls()
				mergeableIndex = -1
				callID := item.Get("call_id").String()
				output := item.Get("output")
				if !awaitingOutputs[callID] {
					// Chat tool messages require a matching assistant tool call.
					user := responsesStandaloneToolOutput(output)
					if user != nil {
						appendRegularMessage(user, false)
					}
					return true
				}
				toolMessage, _ := sjson.SetBytes([]byte(`{"role":"tool","content":""}`), "tool_call_id", callID)
				text, group := responsesToolResult(output, pairedToolOutput)
				toolMessage, _ = sjson.SetBytes(toolMessage, "content", text)
				messages = append(messages, toolMessage)
				relay.toolCount++
				if len(group.parts) > 0 {
					group.callID = callID
					relay.groups = append(relay.groups, group)
				}
				delete(awaitingOutputs, callID)
				if len(awaitingOutputs) == 0 {
					flushMessages()
				}
			default:
				mergeableIndex = -1
			}

			return true
		})
		flushCalls()
		flushReasoning()
		flushMessages()
		flushRelay()
	} else if input.Type == gjson.String {
		msg := []byte(`{}`)
		msg, _ = sjson.SetBytes(msg, "role", "user")
		msg, _ = sjson.SetBytes(msg, "content", input.String())
		messages = append(messages, msg)
	}

	if tools := mergeResponsesRequestChatTools(root); len(tools) > 0 {
		out, _ = sjson.SetRawBytes(out, "tools", joinResponsesRawArray(tools))
	}

	if reasoningEffort.Exists() {
		effort := strings.ToLower(strings.TrimSpace(reasoningEffort.String()))
		if effort != "" {
			out, _ = sjson.SetBytes(out, "reasoning_effort", effort)
		}
	}

	// Convert tool_choice if present
	if toolChoice := root.Get("tool_choice"); toolChoice.Exists() {
		if toolChoice.IsObject() && (toolChoice.Get("type").String() == "function" || toolChoice.Get("type").String() == "custom") {
			choice, _ := sjson.SetBytes([]byte(`{"type":"function","function":{"name":""}}`), "function.name", responsesHistoryToolName(toolChoice))
			out, _ = sjson.SetRawBytes(out, "tool_choice", choice)
		} else {
			out, _ = sjson.SetRawBytes(out, "tool_choice", []byte(toolChoice.Raw))
		}
	}

	return translatorcommon.SetRawArrayItems(out, "messages", messages)
}

// These strings also identify the relay to text-only compatibility models.
const (
	ToolResultImagePlaceholder    = "[Tool returned image content; the images follow in the next user message.]"
	ToolResultDocumentPlaceholder = "[Tool returned document content; the documents follow in the next user message.]"
	ToolResultMediaPlaceholder    = "[Tool returned media content; the attachments follow in the next user message.]"
	ToolResultImageRelayNotice    = "Images returned by the preceding tool call(s):"
	ToolResultDocumentRelayNotice = "Documents returned by the preceding tool call(s):"
	ToolResultMediaRelayNotice    = "Media returned by the preceding tool call(s):"
	ToolResultAttributionPrefix   = "Tool call "
	ToolResultImageOmittedText    = "[image omitted: unsupported by upstream]"
)

type responsesToolMedia struct {
	callID      string
	parts       [][]byte
	image, file bool
}

type responsesToolRelay struct {
	toolCount int
	groups    []responsesToolMedia
}

func (relay responsesToolRelay) userMessage(next []byte) []byte {
	var image, file bool
	parts := [][]byte{nil}
	for _, group := range relay.groups {
		image, file = image || group.image, file || group.file
		if relay.toolCount > 1 {
			parts = append(parts, responsesChatTextPart(ToolResultAttributionPrefix+group.callID+":"))
		}
		parts = append(parts, group.parts...)
	}
	notice := ToolResultImageRelayNotice
	if file && image {
		notice = ToolResultMediaRelayNotice
	} else if file {
		notice = ToolResultDocumentRelayNotice
	}
	parts[0] = responsesChatTextPart(notice)
	if next != nil {
		content := gjson.GetBytes(next, "content")
		if content.Type == gjson.String {
			parts = append(parts, responsesChatTextPart(content.Str))
		} else {
			content.ForEach(func(_, part gjson.Result) bool {
				parts = append(parts, []byte(part.Raw))
				return true
			})
		}
	}
	return translatorcommon.SetRawArrayItems([]byte(`{"role":"user","content":[]}`), "content", parts)
}

func responsesChatTextPart(text string) []byte {
	part, _ := sjson.SetBytes([]byte(`{"type":"text"}`), "text", text)
	return part
}

func responsesChatFilePart(item gjson.Result) []byte {
	if item.Get("type").Str == "file" && item.Get("file").IsObject() {
		item = item.Get("file")
	}
	id, data := item.Get("file_id").Str, item.Get("file_data").Str
	if id == "" && data == "" {
		return nil
	}
	part := []byte(`{"type":"file","file":{}}`)
	if id != "" {
		part, _ = sjson.SetBytes(part, "file.file_id", id)
	}
	if name := item.Get("filename").Str; name != "" {
		part, _ = sjson.SetBytes(part, "file.filename", name)
	}
	if data != "" {
		part, _ = sjson.SetBytes(part, "file.file_data", data)
	}
	return part
}

// Only unwrap a stringified array when every part is a well-formed text or
// image part. Arbitrary tool JSON, including file listings, stays opaque.
func responsesToolImageArray(raw string) (gjson.Result, bool) {
	value := strings.Trim(raw, " \r\n\t")
	if len(value) < 2 || value[0] != '[' || value[len(value)-1] != ']' || !gjson.Valid(value) {
		return gjson.Result{}, false
	}
	array := gjson.Parse(value)
	image := false
	for _, part := range array.Array() {
		switch part.Get("type").Str {
		case "input_text", "output_text", "text":
			if part.Get("text").Type != gjson.String {
				return gjson.Result{}, false
			}
		case "input_image", "image_url":
			address, detail, ok := responsesChatToolImage(part)
			if !ok || !responsesToolImageURL(strings.TrimSpace(address)) {
				return gjson.Result{}, false
			}
			field := "detail"
			if part.Get("type").Str == "image_url" {
				field = "image_url.detail"
			}
			if detail == "" && part.Get(field).Exists() {
				return gjson.Result{}, false
			}
			image = true
		default:
			return gjson.Result{}, false
		}
	}
	return array, image
}

func responsesToolImageURL(address string) bool {
	if strings.ContainsAny(address, " \t\r\n") {
		return false
	}
	if len(address) >= len("data:") && strings.EqualFold(address[:len("data:")], "data:") {
		header, data, ok := strings.Cut(address[len("data:"):], ",")
		kind, _, _ := strings.Cut(header, ";")
		return ok && data != "" && len(kind) > len("image/") && strings.EqualFold(kind[:len("image/")], "image/")
	}
	parsed, err := url.Parse(address)
	return err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Hostname() != ""
}

type toolOutputMode uint8

const (
	pairedToolOutput toolOutputMode = iota
	standaloneToolOutput
	standaloneTextOnly
)

// Paired results keep text on the tool message. Standalone results retain
// their original part order in a user message.
func responsesToolResult(output gjson.Result, mode toolOutputMode) (string, responsesToolMedia) {
	content := output
	if output.Type == gjson.String {
		parsed, ok := responsesToolImageArray(output.Str)
		if !ok {
			return output.Str, responsesToolMedia{}
		}
		content = parsed
	}
	var group responsesToolMedia
	var text []string
	for _, part := range content.Array() {
		value := part.Raw
		switch part.Get("type").Str {
		case "input_image", "image_url":
			address, detail, ok := responsesChatToolImage(part)
			if !ok {
				return responsesToolOutputText(output), responsesToolMedia{}
			}
			group.image = true
			if mode == standaloneTextOnly {
				group.parts = append(group.parts, responsesChatTextPart(ToolResultImageOmittedText))
				continue
			}
			image := []byte(`{"type":"image_url","image_url":{}}`)
			if detail != "" {
				image, _ = sjson.SetBytes(image, "image_url.detail", detail)
			}
			image, _ = sjson.SetBytes(image, "image_url.url", strings.TrimSpace(address))
			group.parts = append(group.parts, image)
			continue
		case "input_file", "file":
			if file := responsesChatFilePart(part); file != nil {
				group.parts = append(group.parts, file)
				group.file = true
				continue
			}
		case "text", "input_text", "output_text":
			if field := part.Get("text"); field.Type == gjson.String {
				value = field.Str
			}
		default:
			if part.Type == gjson.String {
				value = part.Str
			}
		}
		if mode != pairedToolOutput {
			group.parts = append(group.parts, responsesChatTextPart(value))
		} else {
			text = append(text, value)
		}
	}
	if !group.image && !group.file {
		return responsesToolOutputText(output), responsesToolMedia{}
	}
	joined := strings.Join(text, "\n")
	if mode == pairedToolOutput && strings.TrimSpace(joined) == "" {
		switch {
		case group.image && group.file:
			joined = ToolResultMediaPlaceholder
		case group.file:
			joined = ToolResultDocumentPlaceholder
		default:
			joined = ToolResultImagePlaceholder
		}
	}
	return joined, group
}

// OmitOrphanToolImages runs before Chat translation, while standalone results
// can still be distinguished from user attachments. Paired calls retain their
// existing relay handling. Copy only changed spans into a request-owned buffer.
func OmitOrphanToolImages(payload []byte) []byte {
	if !bytes.Contains(payload, []byte(`\u`)) && (!bytes.Contains(payload, []byte("call_output")) || !bytes.Contains(payload, []byte("image"))) {
		return payload
	}
	input := gjson.Parse(unsafe.String(unsafe.SliceData(payload), len(payload))).Get("input")
	if !input.IsArray() {
		return payload
	}
	pending := make(map[string]bool)
	var out []byte
	offset := 0
	input.ForEach(func(_, item gjson.Result) bool {
		switch item.Get("type").Str {
		case "function_call", "custom_tool_call":
			if id := item.Get("call_id").String(); id != "" {
				pending[id] = true
			}
		case "function_call_output", "custom_tool_call_output":
			id := item.Get("call_id").String()
			if pending[id] {
				delete(pending, id)
				return true
			}
			output := item.Get("output")
			_, group := responsesToolResult(output, standaloneTextOnly)
			if !group.image {
				return true
			}
			out = append(out, payload[offset:output.Index]...)
			out = append(out, translatorcommon.JoinRawArray(group.parts)...)
			offset = output.Index + len(output.Raw)
		}
		return true
	})
	if offset == 0 {
		return payload
	}
	return append(out, payload[offset:]...)
}

func responsesStandaloneToolOutput(output gjson.Result) []byte {
	text, group := responsesToolResult(output, standaloneToolOutput)
	if len(group.parts) > 0 {
		return translatorcommon.SetRawArrayItems([]byte(`{"role":"user","content":[]}`), "content", group.parts)
	}
	if strings.TrimSpace(text) == "" {
		return nil
	}
	message, _ := sjson.SetBytes([]byte(`{"role":"user"}`), "content", text)
	return message
}
