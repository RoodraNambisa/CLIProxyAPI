// Package openai provides request translation functionality for OpenAI to Claude Code API compatibility.
// It handles parsing and transforming OpenAI Chat Completions API requests into Claude Code API format,
// extracting model information, system instructions, message contents, and tool declarations.
// The package performs JSON data transformation to ensure compatibility
// between OpenAI API format and Claude Code API's expected format.
package chat_completions

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"strings"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var claudeTranslationIdentity = sync.OnceValue(common.NewClaudeTranslationIdentity)

// ConvertOpenAIRequestToClaude parses and transforms an OpenAI Chat Completions API request into Claude Code API format.
// It extracts the model name, system instruction, message contents, and tool declarations
// from the raw JSON request and returns them in the format expected by the Claude Code API.
// The function performs comprehensive transformation including:
// 1. Model name mapping and parameter extraction (max_tokens, temperature, top_p, etc.)
// 2. Message content conversion from OpenAI to Claude Code format
// 3. Tool call and tool result handling with proper ID mapping
// 4. Image data conversion from OpenAI data URLs to Claude Code base64 format
// 5. Stop sequence and streaming configuration handling
//
// Parameters:
//   - modelName: The name of the model to use for the request
//   - rawJSON: The raw JSON request data from the OpenAI API
//   - stream: A boolean indicating if the request is for a streaming response
//
// Returns:
//   - []byte: The transformed request data in Claude Code API format
func ConvertOpenAIRequestToClaude(modelName string, inputRawJSON []byte, stream bool) []byte {
	return convertOpenAIRequestToClaude(modelName, inputRawJSON, stream, false)
}

// ConvertOpenAIRequestToClaudeWithCompat preserves assistant reasoning content
// as unsigned thinking history for configured compatibility endpoints.
func ConvertOpenAIRequestToClaudeWithCompat(modelName string, inputRawJSON []byte, stream bool) []byte {
	return convertOpenAIRequestToClaude(modelName, inputRawJSON, stream, true)
}

func convertOpenAIRequestToClaude(modelName string, inputRawJSON []byte, stream, preserveThinking bool) []byte {
	return translateRequest(modelName, inputRawJSON, stream, translator.RequestOptions{PreserveThinking: preserveThinking})
}

func translateRequest(modelName string, inputRawJSON []byte, stream bool, options translator.RequestOptions) []byte {
	preserveThinking := options.PreserveThinking
	rawJSON := inputRawJSON

	userID := claudeTranslationIdentity()

	// Base Claude Code API template with default max_tokens value
	out := []byte(fmt.Sprintf(`{"model":"","max_tokens":32000,"messages":[],"metadata":{"user_id":"%s"}}`, userID))

	root := gjson.ParseBytes(rawJSON)

	out = applyChatReasoningEffort(out, root, modelName, options)
	// Model mapping to specify which Claude Code model to use
	out, _ = sjson.SetBytes(out, "model", modelName)

	// Max tokens configuration with fallback to default value
	if maxTokens := root.Get("max_tokens"); maxTokens.Exists() {
		out, _ = sjson.SetBytes(out, "max_tokens", maxTokens.Int())
	}

	// Temperature setting for controlling response randomness
	if temp := root.Get("temperature"); temp.Exists() {
		out, _ = sjson.SetBytes(out, "temperature", temp.Float())
	} else if topP := root.Get("top_p"); topP.Exists() {
		// Top P setting for nucleus sampling (filtered out if temperature is set)
		out, _ = sjson.SetBytes(out, "top_p", topP.Float())
	}

	// Stop sequences configuration for custom termination conditions
	if stop := root.Get("stop"); stop.Exists() {
		if stop.IsArray() {
			var stopSequences []string
			stop.ForEach(func(_, value gjson.Result) bool {
				stopSequences = append(stopSequences, value.String())
				return true
			})
			if len(stopSequences) > 0 {
				out, _ = sjson.SetBytes(out, "stop_sequences", stopSequences)
			}
		} else {
			out, _ = sjson.SetBytes(out, "stop_sequences", []string{stop.String()})
		}
	}

	// Stream configuration to enable or disable streaming responses
	out, _ = sjson.SetBytes(out, "stream", stream)

	out = applyChatTools(out, root)
	return applyChatMessages(out, root.Get("messages"), preserveThinking)
}

func applyChatReasoningEffort(out []byte, root gjson.Result, modelName string, options translator.RequestOptions) []byte {
	// Convert OpenAI reasoning_effort to Claude thinking config.
	if v := root.Get("reasoning_effort"); v.Exists() {
		effort := strings.ToLower(strings.TrimSpace(v.String()))
		if effort != "" {
			mi := options.Model(modelName, "claude")
			supportsAdaptive := mi != nil && mi.Thinking != nil && len(mi.Thinking.Levels) > 0
			supportsMax := supportsAdaptive && thinking.HasLevel(mi.Thinking.Levels, string(thinking.LevelMax))

			// Claude 4.6 supports adaptive thinking with output_config.effort.
			// MapToClaudeEffort normalizes levels (e.g. minimal→low, xhigh→high) to avoid
			// validation errors since validate treats same-provider unsupported levels as errors.
			if supportsAdaptive {
				switch effort {
				case "none":
					out, _ = sjson.SetBytes(out, "thinking.type", "disabled")
					out, _ = sjson.DeleteBytes(out, "thinking.budget_tokens")
					out, _ = sjson.DeleteBytes(out, "output_config.effort")
				case "auto":
					out, _ = sjson.SetBytes(out, "thinking.type", "adaptive")
					out, _ = sjson.DeleteBytes(out, "thinking.budget_tokens")
					out, _ = sjson.DeleteBytes(out, "output_config.effort")
				default:
					if mapped, ok := thinking.MapToClaudeEffort(effort, supportsMax); ok {
						effort = mapped
					}
					out, _ = sjson.SetBytes(out, "thinking.type", "adaptive")
					out, _ = sjson.DeleteBytes(out, "thinking.budget_tokens")
					out, _ = sjson.SetBytes(out, "output_config.effort", effort)
				}
			} else {
				// Legacy/manual thinking (budget_tokens).
				budget, ok := thinking.ConvertLevelToBudget(effort)
				if ok {
					switch budget {
					case 0:
						out, _ = sjson.SetBytes(out, "thinking.type", "disabled")
					case -1:
						out, _ = sjson.SetBytes(out, "thinking.type", "enabled")
					default:
						if budget > 0 {
							out, _ = sjson.SetBytes(out, "thinking.type", "enabled")
							out, _ = sjson.SetBytes(out, "thinking.budget_tokens", budget)
						}
					}
				}
			}
		}
	}
	return out
}

// Helper for generating tool call IDs in the form: toolu_<alphanum>
// This ensures unique identifiers for tool calls in the Claude Code format
func genToolCallID() string {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	var b strings.Builder
	// 24 chars random suffix for uniqueness
	for i := 0; i < 24; i++ {
		n, _ := rand.Int(rand.Reader, big.NewInt(int64(len(letters))))
		b.WriteByte(letters[n.Int64()])
	}
	return "toolu_" + b.String()
}

func applyChatMessages(out []byte, messages gjson.Result, preserveThinking bool) []byte {
	if !messages.IsArray() {
		return out
	}
	lastToolMessage := make(map[string]gjson.Result)
	messages.ForEach(func(_, message gjson.Result) bool {
		if message.Get("role").String() == "tool" {
			if id := message.Get("tool_call_id").String(); id != "" {
				lastToolMessage[id] = message
			}
		}
		return true
	})
	emittedToolResults := make(map[string]bool)
	var systems, history [][]byte
	messages.ForEach(func(_, message gjson.Result) bool {
		role := message.Get("role").String()
		contentResult := message.Get("content")
		if common.IsClaudeSystemInputRole(role) {
			role = "system"
		}

		switch role {
		case "system":
			systems = append(systems, common.ClaudeSystemInputBlocks(contentResult, message)...)
		case "assistant", "user":
			history = append(history, chatClaudeTurn(message, role, contentResult, preserveThinking))
		case "tool":
			// Handle tool result messages conversion
			toolCallID := message.Get("tool_call_id").String()
			targetMessage := message
			if toolCallID != "" {
				if emittedToolResults[toolCallID] {
					return true
				}
				emittedToolResults[toolCallID] = true
				targetMessage = lastToolMessage[toolCallID]
			}
			history = append(history, chatClaudeToolResult(targetMessage, toolCallID))
		}
		return true
	})
	if len(systems) > 0 {
		out = common.SetRawArrayItems(out, "system", systems)
		// Keep a minimal turn for system-only input.
		if len(history) == 0 {
			history = append(history, []byte(`{"role":"user","content":[{"type":"text","text":""}]}`))
		}
	}
	return common.SetRawArrayItems(out, "messages", history)
}

func chatClaudeTurn(message gjson.Result, role string, contentResult gjson.Result, preserveThinking bool) []byte {
	var parts [][]byte
	msg := []byte(`{"role":"","content":[]}`)
	msg, _ = sjson.SetBytes(msg, "role", role)
	if preserveThinking && role == "assistant" {
		if text := message.Get("reasoning_content"); text.Type == gjson.String && strings.TrimSpace(text.String()) != "" {
			part := []byte(`{"type":"thinking","thinking":"","signature":""}`)
			part, _ = sjson.SetBytes(part, "thinking", text.String())
			parts = append(parts, part)
		}
	}

	// Handle content based on its type (string or array)
	if contentResult.Exists() && contentResult.Type == gjson.String && contentResult.String() != "" {
		part := []byte(`{"type":"text","text":""}`)
		part, _ = sjson.SetBytes(part, "text", contentResult.String())
		parts = append(parts, part)
	} else if contentResult.Exists() && contentResult.IsArray() {
		contentResult.ForEach(func(_, part gjson.Result) bool {
			claudePart := convertOpenAIContentPartToClaudePart(part)
			if claudePart != "" {
				parts = append(parts, []byte(claudePart))
			}
			return true
		})
	}

	// Handle tool calls (for assistant messages)
	if toolCalls := message.Get("tool_calls"); toolCalls.Exists() && toolCalls.IsArray() && role == "assistant" {
		toolCalls.ForEach(func(_, toolCall gjson.Result) bool {
			if toolCall.Get("type").String() == "function" {
				toolCallID := toolCall.Get("id").String()
				if toolCallID == "" {
					toolCallID = genToolCallID()
				}

				function := toolCall.Get("function")
				toolUse := []byte(`{"type":"tool_use","id":"","name":"","input":{}}`)
				toolUse, _ = sjson.SetBytes(toolUse, "id", toolCallID)
				toolUse, _ = sjson.SetBytes(toolUse, "name", function.Get("name").String())

				if args := function.Get("arguments").String(); gjson.Valid(args) {
					if parsed := gjson.Parse(args); parsed.IsObject() {
						toolUse, _ = sjson.SetRawBytes(toolUse, "input", []byte(parsed.Raw))
					}
				}
				parts = append(parts, toolUse)
			}
			return true
		})
	}
	return common.SetRawArrayItems(msg, "content", parts)
}

func chatClaudeToolResult(targetMessage gjson.Result, toolCallID string) []byte {
	toolContentResult := targetMessage.Get("content")

	msg := []byte(`{"role":"user","content":[{"type":"tool_result","tool_use_id":"","content":""}]}`)
	msg, _ = sjson.SetBytes(msg, "content.0.tool_use_id", toolCallID)
	toolResultContent, toolResultContentRaw := convertOpenAIToolResultContent(toolContentResult)
	if toolResultContentRaw {
		msg, _ = sjson.SetRawBytes(msg, "content.0.content", []byte(toolResultContent))
	} else {
		msg, _ = sjson.SetBytes(msg, "content.0.content", toolResultContent)
	}
	if cache := targetMessage.Get("cache_control"); cache.IsObject() {
		msg, _ = sjson.SetRawBytes(msg, "content.0.cache_control", []byte(cache.Raw))
	}
	return msg
}

func applyChatTools(out []byte, root gjson.Result) []byte {
	if tools := root.Get("tools"); tools.IsArray() {
		var functions [][]byte
		tools.ForEach(func(_, tool gjson.Result) bool {
			if tool.Get("type").String() == "function" {
				function := tool.Get("function")
				anthropicTool := []byte(`{"name":"","description":""}`)
				anthropicTool, _ = sjson.SetBytes(anthropicTool, "name", function.Get("name").String())
				anthropicTool, _ = sjson.SetBytes(anthropicTool, "description", function.Get("description").String())

				// Convert parameters schema for the tool
				if parameters := function.Get("parameters"); parameters.Exists() {
					anthropicTool, _ = sjson.SetRawBytes(anthropicTool, "input_schema", []byte(parameters.Raw))
				} else if parameters := function.Get("parametersJsonSchema"); parameters.Exists() {
					anthropicTool, _ = sjson.SetRawBytes(anthropicTool, "input_schema", []byte(parameters.Raw))
				}

				functions = append(functions, anthropicTool)
			}
			return true
		})
		out = common.SetRawArrayItems(out, "tools", functions)
	}
	// Tool choice mapping from OpenAI format to Claude Code format
	if toolChoice := root.Get("tool_choice"); toolChoice.Exists() {
		switch toolChoice.Type {
		case gjson.String:
			choice := toolChoice.String()
			switch choice {
			case "none":
				// Don't set tool_choice, Claude Code will not use tools
			case "auto":
				out, _ = sjson.SetRawBytes(out, "tool_choice", []byte(`{"type":"auto"}`))
			case "required":
				out, _ = sjson.SetRawBytes(out, "tool_choice", []byte(`{"type":"any"}`))
			}
		case gjson.JSON:
			// Specific tool choice mapping
			if toolChoice.Get("type").String() == "function" {
				functionName := toolChoice.Get("function.name").String()
				toolChoiceJSON := []byte(`{"type":"tool","name":""}`)
				toolChoiceJSON, _ = sjson.SetBytes(toolChoiceJSON, "name", functionName)
				out, _ = sjson.SetRawBytes(out, "tool_choice", toolChoiceJSON)
			}
		default:
		}
	}

	return out
}

func convertOpenAIContentPartToClaudePart(part gjson.Result) string {
	switch part.Get("type").String() {
	case "text":
		textPart := []byte(`{"type":"text","text":""}`)
		textPart, _ = sjson.SetBytes(textPart, "text", part.Get("text").String())
		return string(textPart)

	case "image_url":
		return convertOpenAIImageURLToClaudePart(part.Get("image_url.url").String())

	case "file":
		fileData := part.Get("file.file_data").String()
		if strings.HasPrefix(fileData, "data:") {
			semicolonIdx := strings.Index(fileData, ";")
			commaIdx := strings.Index(fileData, ",")
			if semicolonIdx != -1 && commaIdx != -1 && commaIdx > semicolonIdx {
				mediaType := strings.TrimPrefix(fileData[:semicolonIdx], "data:")
				data := fileData[commaIdx+1:]
				docPart := []byte(`{"type":"document","source":{"type":"base64","media_type":"","data":""}}`)
				docPart, _ = sjson.SetBytes(docPart, "source.media_type", mediaType)
				docPart, _ = sjson.SetBytes(docPart, "source.data", data)
				return string(docPart)
			}
		}
	}

	return ""
}

func convertOpenAIImageURLToClaudePart(imageURL string) string {
	if imageURL == "" {
		return ""
	}

	if strings.HasPrefix(imageURL, "data:") {
		parts := strings.SplitN(imageURL, ",", 2)
		if len(parts) != 2 {
			return ""
		}

		mediaTypePart := strings.SplitN(parts[0], ";", 2)[0]
		mediaType := strings.TrimPrefix(mediaTypePart, "data:")
		if mediaType == "" {
			mediaType = "application/octet-stream"
		}

		imagePart := []byte(`{"type":"image","source":{"type":"base64","media_type":"","data":""}}`)
		imagePart, _ = sjson.SetBytes(imagePart, "source.media_type", mediaType)
		imagePart, _ = sjson.SetBytes(imagePart, "source.data", parts[1])
		return string(imagePart)
	}

	imagePart := []byte(`{"type":"image","source":{"type":"url","url":""}}`)
	imagePart, _ = sjson.SetBytes(imagePart, "source.url", imageURL)
	return string(imagePart)
}

func convertOpenAIToolResultContent(content gjson.Result) (string, bool) {
	if !content.Exists() {
		return "", false
	}

	if content.Type == gjson.String {
		return content.String(), false
	}

	if content.IsArray() {
		claudeContent := []byte("[]")
		partCount := 0

		content.ForEach(func(_, part gjson.Result) bool {
			if part.Type == gjson.String {
				textPart := []byte(`{"type":"text","text":""}`)
				textPart, _ = sjson.SetBytes(textPart, "text", part.String())
				claudeContent, _ = sjson.SetRawBytes(claudeContent, "-1", textPart)
				partCount++
				return true
			}

			claudePart := convertOpenAIContentPartToClaudePart(part)
			if claudePart != "" {
				claudeContent, _ = sjson.SetRawBytes(claudeContent, "-1", []byte(claudePart))
				partCount++
			}
			return true
		})

		if partCount > 0 || len(content.Array()) == 0 {
			return string(claudeContent), true
		}

		return content.Raw, false
	}

	if content.IsObject() {
		claudePart := convertOpenAIContentPartToClaudePart(content)
		if claudePart != "" {
			claudeContent := []byte("[]")
			claudeContent, _ = sjson.SetRawBytes(claudeContent, "-1", []byte(claudePart))
			return string(claudeContent), true
		}
		return content.Raw, false
	}

	return content.Raw, false
}
