// Package openai provides response translation functionality for Codex to OpenAI API compatibility.
// This package handles the conversion of Codex API responses into OpenAI Chat Completions-compatible
// JSON format, transforming streaming events and non-streaming responses into the format
// expected by OpenAI API clients. It supports both streaming and non-streaming modes,
// handling text content, tool calls, reasoning content, and usage metadata appropriately.
package chat_completions

import (
	"bytes"
	"context"
	"crypto/sha256"
	"strings"
	"time"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var (
	dataTag = []byte("data:")
)

// ConvertCliToOpenAIParams holds parameters for response conversion.
type ConvertCliToOpenAIParams struct {
	ResponseID            string
	CreatedAt             int64
	Model                 string
	FunctionCallIndex     int
	toolCallStates        map[string]*toolCallStreamState
	terminalEmitted       bool
	messages              chatMessageText
	reasoningDone         map[string]bool
	LastImageHashByItemID map[string][32]byte
}

// ConvertCodexResponseToOpenAI translates a single chunk of a streaming response from the
// Codex API format to the OpenAI Chat Completions streaming format.
// It processes various Codex event types and transforms them into OpenAI-compatible JSON responses.
// The function handles text content, tool calls, reasoning content, and usage metadata, outputting
// responses that match the OpenAI API format. It supports incremental updates for streaming responses.
//
// Parameters:
//   - ctx: The context for the request, used for cancellation and timeout handling
//   - modelName: The name of the model being used for the response
//   - rawJSON: The raw JSON response from the Codex API
//   - param: A pointer to a parameter object for maintaining state between calls
//
// Returns:
//   - [][]byte: A slice of OpenAI-compatible JSON responses
func ConvertCodexResponseToOpenAI(_ context.Context, modelName string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) [][]byte {
	if *param == nil {
		*param = &ConvertCliToOpenAIParams{
			Model:             modelName,
			CreatedAt:         0,
			ResponseID:        "",
			FunctionCallIndex: -1,
		}
	}

	if !bytes.HasPrefix(rawJSON, dataTag) {
		return [][]byte{}
	}
	rawJSON = bytes.TrimSpace(rawJSON[5:])

	// Initialize the OpenAI SSE template.
	template := []byte(`{"id":"","object":"chat.completion.chunk","created":12345,"model":"model","choices":[{"index":0,"delta":{},"finish_reason":null,"native_finish_reason":null}]}`)

	rootResult := gjson.ParseBytes(rawJSON)

	typeResult := rootResult.Get("type")
	dataType := typeResult.String()
	p := (*param).(*ConvertCliToOpenAIParams)
	if dataType == "response.created" {
		id := rootResult.Get("response.id").Str
		if id != p.ResponseID || p.terminalEmitted {
			*p = ConvertCliToOpenAIParams{FunctionCallIndex: -1, ResponseID: strings.Clone(id)}
		}
		p.CreatedAt = rootResult.Get("response.created_at").Int()
		p.Model = strings.Clone(rootResult.Get("response.model").Str)
		return nil
	}
	if p.terminalEmitted {
		return nil
	}
	terminal := dataType == "response.completed" || dataType == "response.incomplete" || dataType == "response.done"
	if terminal {
		if p.ResponseID == "" {
			p.ResponseID = strings.Clone(rootResult.Get("response.id").Str)
		}
		if p.CreatedAt == 0 {
			p.CreatedAt = rootResult.Get("response.created_at").Int()
		}
	}

	partialImage := dataType == "response.image_generation_call.partial_image"
	if partialImage ||
		(dataType == "response.output_item.done" && rootResult.Get("item.type").Str == "image_generation_call") {
		return p.imageEvent(template, modelName, rootResult, partialImage)
	}
	template = p.chatChunk(template, modelName, rootResult.Get("model"), rootResult.Get("response.usage"))

	messageChunks, handled := p.messages.chunks(dataType, rootResult, template, terminal)
	if handled {
		return messageChunks
	}
	if chunks, handled := convertCodexToolEvent(p, rootResult, template, originalRequestRawJSON); handled {
		return chunks
	}
	if dataType == "response.reasoning_summary_text.delta" || dataType == "response.reasoning_text.delta" {
		if deltaResult := rootResult.Get("delta"); deltaResult.Exists() {
			template, _ = sjson.SetBytes(template, "choices.0.delta.role", "assistant")
			template, _ = sjson.SetBytes(template, "choices.0.delta.reasoning_content", p.messages.reasoningDelta(deltaResult.String(), false, false))
		}
	} else if dataType == "response.reasoning_summary_text.done" || dataType == "response.reasoning_text.done" {
		key := dataType + "|" + rootResult.Get("item_id").String() + "|" + rootResult.Get("output_index").Raw + "|" + rootResult.Get("content_index").Raw + "|" + rootResult.Get("summary_index").Raw
		if p.reasoningDone[key] {
			return nil
		}
		if p.reasoningDone == nil {
			p.reasoningDone = make(map[string]bool)
		}
		p.reasoningDone[key] = true
		template, _ = sjson.SetBytes(template, "choices.0.delta.role", "assistant")
		template, _ = sjson.SetBytes(template, "choices.0.delta.reasoning_content", "\n\n")
		p.messages.newlines = 2
	} else if terminal {
		p.terminalEmitted = true
		finishReason, nativeFinishReason := codexOpenAIFinishReason(rootResult, p.FunctionCallIndex != -1)
		template, _ = sjson.SetBytes(template, "choices.0.finish_reason", finishReason)
		template, _ = sjson.SetBytes(template, "choices.0.native_finish_reason", nativeFinishReason)
		// Preserve the single partial terminal chunk when the final snapshot supplied text.
		if dataType == "response.incomplete" && len(messageChunks) > 0 {
			last := len(messageChunks) - 1
			template, _ = sjson.SetRawBytes(template, "choices.0.delta", []byte(gjson.GetBytes(messageChunks[last], "choices.0.delta").Raw))
			messageChunks = messageChunks[:last]
		}
		return append(messageChunks, template)
	} else if dataType == "response.output_item.done" {
		return nil
	} else {
		return [][]byte{}
	}

	return [][]byte{template}
}

func applyCodexChatUsage(template []byte, usageResult gjson.Result) []byte {
	if !usageResult.Exists() {
		return template
	}
	if outputTokensResult := usageResult.Get("output_tokens"); outputTokensResult.Exists() {
		template, _ = sjson.SetBytes(template, "usage.completion_tokens", outputTokensResult.Int())
	}
	if totalTokensResult := usageResult.Get("total_tokens"); totalTokensResult.Exists() {
		template, _ = sjson.SetBytes(template, "usage.total_tokens", totalTokensResult.Int())
	}
	if inputTokensResult := usageResult.Get("input_tokens"); inputTokensResult.Exists() {
		template, _ = sjson.SetBytes(template, "usage.prompt_tokens", inputTokensResult.Int())
	}
	if cachedTokensResult := usageResult.Get("input_tokens_details.cached_tokens"); cachedTokensResult.Exists() {
		template, _ = sjson.SetBytes(template, "usage.prompt_tokens_details.cached_tokens", cachedTokensResult.Int())
	}
	if cacheWriteTokensResult := usageResult.Get("input_tokens_details.cache_write_tokens"); cacheWriteTokensResult.Exists() {
		template, _ = sjson.SetBytes(template, "usage.prompt_tokens_details.cached_creation_tokens", cacheWriteTokensResult.Int())
	}
	if reasoningTokensResult := usageResult.Get("output_tokens_details.reasoning_tokens"); reasoningTokensResult.Exists() {
		template, _ = sjson.SetBytes(template, "usage.completion_tokens_details.reasoning_tokens", reasoningTokensResult.Int())
	}
	return template
}

func (p *ConvertCliToOpenAIParams) chatChunk(template []byte, modelName string, modelResult, usage gjson.Result) []byte {
	// Extract and set the model version.
	cachedModel := p.Model
	if modelResult.Exists() {
		template, _ = sjson.SetBytes(template, "model", modelResult.String())
	} else if cachedModel != "" {
		template, _ = sjson.SetBytes(template, "model", cachedModel)
	} else if modelName != "" {
		template, _ = sjson.SetBytes(template, "model", modelName)
	}

	template, _ = sjson.SetBytes(template, "created", p.CreatedAt)

	// Extract and set the response ID.
	template, _ = sjson.SetBytes(template, "id", p.ResponseID)

	return applyCodexChatUsage(template, usage)
}

// Read image fields in one pass; looking up every optional field separately
// repeatedly scans the entire Base64 string when the field is absent.
func (p *ConvertCliToOpenAIParams) imageEvent(template []byte, modelName string, event gjson.Result, partial bool) [][]byte {
	var model, usage gjson.Result
	var id, data, format string
	event.ForEach(func(key, value gjson.Result) bool {
		switch key.Str {
		case "item_id":
			if partial {
				id = value.String()
			}
		case "partial_image_b64":
			if partial {
				data = value.String()
			}
		case "output_format":
			if partial {
				format = value.String()
			}
		case "item":
			if partial {
				return true
			}
			value.ForEach(func(k, v gjson.Result) bool {
				switch k.Str {
				case "id":
					id = v.String()
				case "result":
					data = v.String()
				case "output_format":
					format = v.String()
				}
				return true
			})
		case "model":
			model = value
		case "response":
			usage = value.Get("usage")
		}
		return true
	})
	return p.imageChunk(p.chatChunk(template, modelName, model, usage), id, data, format)
}

// Partial and final frames sometimes contain the same image. Retain only
// its last digest per item, and insert the large payload after the metadata.
func (p *ConvertCliToOpenAIParams) imageChunk(template []byte, itemID, b64, outputFormat string) [][]byte {
	if b64 == "" {
		return [][]byte{}
	}
	if itemID != "" {
		if p.LastImageHashByItemID == nil {
			p.LastImageHashByItemID = make(map[string][32]byte)
		}
		hash := sha256.Sum256([]byte(b64))
		if last, ok := p.LastImageHashByItemID[itemID]; ok && last == hash {
			return [][]byte{}
		}
		// Parsed identifiers may share storage with a multi-megabyte frame.
		p.LastImageHashByItemID[strings.Clone(itemID)] = hash
	}

	template, _ = sjson.SetBytes(template, "choices.0.delta.role", "assistant")
	template, _ = sjson.SetRawBytes(template, "choices.0.delta.images", []byte(`[{"type":"image_url","image_url":{"url":""},"index":0}]`))
	imageURL := "data:" + mimeTypeFromCodexOutputFormat(outputFormat) + ";base64," + b64
	template, _ = sjson.SetBytes(template, "choices.0.delta.images.0.image_url.url", imageURL)
	return [][]byte{template}
}

// ConvertCodexResponseToOpenAINonStream converts a non-streaming Codex response to a non-streaming OpenAI response.
// This function processes the complete Codex response and transforms it into a single OpenAI-compatible
// JSON response. It handles message content, tool calls, reasoning content, and usage metadata, combining all
// the information into a single response that matches the OpenAI API format.
//
// Parameters:
//   - ctx: The context for the request, used for cancellation and timeout handling
//   - modelName: The name of the model being used for the response (unused in current implementation)
//   - rawJSON: The raw JSON response from the Codex API
//   - param: A pointer to a parameter object for the conversion (unused in current implementation)
//
// Returns:
//   - []byte: An OpenAI-compatible JSON response containing all message content and metadata
func ConvertCodexResponseToOpenAINonStream(_ context.Context, _ string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, _ *any) []byte {
	rootResult := gjson.ParseBytes(rawJSON)
	// Only terminal response payloads can form a non-stream result.
	responseType := rootResult.Get("type").String()
	if responseType != "response.completed" && responseType != "response.incomplete" && responseType != "response.done" {
		return []byte{}
	}

	unixTimestamp := time.Now().Unix()

	responseResult := rootResult.Get("response")

	template := []byte(`{"id":"","object":"chat.completion","created":123456,"model":"model","choices":[{"index":0,"message":{"role":"assistant","content":null,"reasoning_content":null,"tool_calls":null},"finish_reason":null,"native_finish_reason":null}]}`)

	// Extract and set the model version.
	if modelResult := responseResult.Get("model"); modelResult.Exists() {
		template, _ = sjson.SetBytes(template, "model", modelResult.String())
	}

	// Extract and set the creation timestamp.
	if createdAtResult := responseResult.Get("created_at"); createdAtResult.Exists() {
		template, _ = sjson.SetBytes(template, "created", createdAtResult.Int())
	} else {
		template, _ = sjson.SetBytes(template, "created", unixTimestamp)
	}

	// Extract and set the response ID.
	if idResult := responseResult.Get("id"); idResult.Exists() {
		template, _ = sjson.SetBytes(template, "id", idResult.String())
	}
	template = applyCodexChatUsage(template, responseResult.Get("usage"))

	// Process the output array for content and function calls
	var toolCalls [][]byte
	var images [][]byte
	outputResult := responseResult.Get("output")
	if outputResult.IsArray() {
		outputArray := outputResult.Array()
		var contentText, reasoningText strings.Builder
		var messages chatMessageText

		for _, outputItem := range outputArray {
			outputType := outputItem.Get("type").String()

			switch outputType {
			case "reasoning":
				// Extract reasoning content from summary
				if summaryResult := outputItem.Get("summary"); summaryResult.IsArray() {
					summaryArray := summaryResult.Array()
					for _, summaryItem := range summaryArray {
						if summaryItem.Get("type").String() == "summary_text" {
							reasoningText.WriteString(messages.reasoningDelta(summaryItem.Get("text").Str, false, false))
						}
					}
				}
				for _, content := range outputItem.Get("content").Array() {
					if content.Get("type").String() == "reasoning_text" {
						reasoningText.WriteString(messages.reasoningDelta(content.Get("text").Str, false, false))
					}
				}
			case "message":
				if value := codexMessageContent(outputItem); value != "" {
					field, text := messages.delta(translatorcommon.CodexMessageText{Text: value, First: true, Commentary: outputItem.Get("phase").Str == "commentary"})
					if field == "content" {
						contentText.WriteString(text)
					} else {
						reasoningText.WriteString(text)
					}
				}
			case "function_call", "custom_tool_call":
				toolCalls = append(toolCalls, codexOpenAIClientToolCall(outputItem, originalRequestRawJSON))
			case "image_generation_call":
				b64 := outputItem.Get("result").String()
				if b64 == "" {
					break
				}
				outputFormat := outputItem.Get("output_format").String()
				mimeType := mimeTypeFromCodexOutputFormat(outputFormat)
				imageURL := "data:" + mimeType + ";base64," + b64

				imagePayload := []byte(`{"type":"image_url","image_url":{"url":""}}`)
				imagePayload, _ = sjson.SetBytes(imagePayload, "index", len(images))
				imagePayload, _ = sjson.SetBytes(imagePayload, "image_url.url", imageURL)
				images = append(images, imagePayload)
			}
		}

		// Set content and reasoning content if found
		if contentText.Len() > 0 {
			template, _ = sjson.SetBytes(template, "choices.0.message.content", contentText.String())
		}

		if reasoningText.Len() > 0 {
			template, _ = sjson.SetBytes(template, "choices.0.message.reasoning_content", reasoningText.String())
		}

		// Add tool calls if any
		if len(toolCalls) > 0 {
			template, _ = sjson.SetRawBytes(template, "choices.0.message.tool_calls", translatorcommon.JoinRawArray(toolCalls))
		}

		// Add images if any
		if len(images) > 0 {
			template, _ = sjson.SetRawBytes(template, "choices.0.message.images", translatorcommon.JoinRawArray(images))
		}
	}

	// A partial response keeps its native stop reason even when it contains tools.
	status := responseResult.Get("status").String()
	if status == "completed" || status == "incomplete" || responseType == "response.incomplete" {
		finishReason, nativeFinishReason := codexOpenAIFinishReason(rootResult, len(toolCalls) > 0)
		template, _ = sjson.SetBytes(template, "choices.0.finish_reason", finishReason)
		template, _ = sjson.SetBytes(template, "choices.0.native_finish_reason", nativeFinishReason)
	}

	return template
}

// buildReverseMapFromOriginalOpenAI builds a map of shortened tool name -> original tool name
// from the original OpenAI-style request JSON using the same shortening logic.
func buildReverseMapFromOriginalOpenAI(original []byte) map[string]string {
	shortNames, _ := codexOpenAIToolNames(original)
	reverse := make(map[string]string, len(shortNames))
	for original, short := range shortNames {
		reverse[short] = original
	}
	return reverse
}

func mimeTypeFromCodexOutputFormat(outputFormat string) string {
	if outputFormat == "" {
		return "image/png"
	}
	if strings.Contains(outputFormat, "/") {
		return outputFormat
	}
	switch strings.ToLower(outputFormat) {
	case "png":
		return "image/png"
	case "jpg", "jpeg":
		return "image/jpeg"
	case "webp":
		return "image/webp"
	case "gif":
		return "image/gif"
	default:
		return "image/png"
	}
}
