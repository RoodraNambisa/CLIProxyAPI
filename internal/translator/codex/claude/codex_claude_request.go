// Package claude provides request translation functionality for Claude Code API compatibility.
// It handles parsing and transforming Claude Code API requests into the internal client format,
// extracting model information, system instructions, message contents, and tool declarations.
// The package also performs JSON data cleaning and transformation to ensure compatibility
// between Claude Code API format and the internal client's expected format.
package claude

import (
	"fmt"
	"strconv"
	"strings"

	sigcompat "github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ConvertClaudeRequestToCodex parses and transforms a Claude Code API request into the internal client format.
// It extracts the model name, system instruction, message contents, and tool declarations
// from the raw JSON request and returns them in the format expected by the internal client.
// The function performs the following transformations:
// 1. Sets up a template with the model name and empty instructions field
// 2. Processes system messages and converts them to developer input content
// 3. Transforms message contents (text, image, tool_use, tool_result) to appropriate formats
// 4. Converts tools declarations to the expected format
// 5. Adds additional configuration parameters for the Codex API
// 6. Maps Claude thinking configuration to Codex reasoning settings
//
// Parameters:
//   - modelName: The name of the model to use for the request
//   - rawJSON: The raw JSON request data from the Claude Code API
//   - stream: A boolean indicating if the request is for a streaming response (unused in current implementation)
//
// Returns:
//   - []byte: The transformed request data in internal client format
func ConvertClaudeRequestToCodex(modelName string, inputRawJSON []byte, stream bool) []byte {
	return convertClaudeRequestToCodex(modelName, inputRawJSON, stream, false)
}

// ConvertClaudeRequestToCodexWithCompat also preserves unsigned reasoning
// placeholders for explicitly configured compatibility endpoints.
func ConvertClaudeRequestToCodexWithCompat(modelName string, inputRawJSON []byte, stream bool) []byte {
	return convertClaudeRequestToCodex(modelName, inputRawJSON, stream, true)
}

func convertClaudeRequestToCodex(modelName string, inputRawJSON []byte, _ bool, preserveEmptyThinking bool) []byte {
	rawJSON := inputRawJSON

	template := []byte(`{"model":"","instructions":"","input":[]}`)

	rootResult := gjson.ParseBytes(rawJSON)
	for _, key := range []string{"max_tokens", "max_output_tokens"} {
		if v := rootResult.Get(key); v.Type == gjson.Number {
			template, _ = sjson.SetRawBytes(template, "max_output_tokens", []byte(v.Raw))
			break
		}
	}
	template, _ = sjson.SetBytes(template, "model", modelName)
	inputItems := make([][]byte, 0, 16)

	inputItems = appendClaudeSystem(inputItems, rootResult)
	inputItems = appendClaudeMessages(inputItems, rootResult, rawJSON, preserveEmptyThinking)
	template = setClaudeTools(template, rootResult)

	// Default to parallel tool calls unless tool_choice explicitly disables them.
	parallelToolCalls := true
	if disableParallelToolUse := rootResult.Get("tool_choice.disable_parallel_tool_use"); disableParallelToolUse.Exists() {
		parallelToolCalls = !disableParallelToolUse.Bool()
	}

	// Add additional configuration parameters for the Codex API.
	template, _ = sjson.SetBytes(template, "parallel_tool_calls", parallelToolCalls)

	// Convert thinking.budget_tokens to reasoning.effort.
	reasoningEffort := "medium"
	if thinkingConfig := rootResult.Get("thinking"); thinkingConfig.Exists() && thinkingConfig.IsObject() {
		switch thinkingConfig.Get("type").String() {
		case "enabled":
			if budgetTokens := thinkingConfig.Get("budget_tokens"); budgetTokens.Exists() {
				budget := int(budgetTokens.Int())
				if effort, ok := thinking.ConvertBudgetToLevel(budget); ok && effort != "" {
					reasoningEffort = effort
				}
			}
		case "adaptive", "auto":
			// Adaptive thinking can carry an explicit effort in output_config.effort (Claude 4.6).
			// Pass through directly; ApplyThinking handles clamping to target model's levels.
			effort := ""
			if v := rootResult.Get("output_config.effort"); v.Exists() && v.Type == gjson.String {
				effort = strings.ToLower(strings.TrimSpace(v.String()))
			}
			if effort != "" {
				reasoningEffort = effort
			} else {
				reasoningEffort = string(thinking.LevelXHigh)
			}
		case "disabled":
			if effort, ok := thinking.ConvertBudgetToLevel(0); ok && effort != "" {
				reasoningEffort = effort
			}
		}
	}
	template, _ = sjson.SetBytes(template, "reasoning.effort", reasoningEffort)
	// Summary visibility is applied from the source protocol by the registry.
	serviceTier := ""
	if tier := rootResult.Get("service_tier"); tier.Type == gjson.String {
		switch strings.ToLower(strings.TrimSpace(tier.String())) {
		case "fast", "priority":
			serviceTier = "priority"
		}
	}
	if speed := rootResult.Get("speed"); speed.Type == gjson.String && speed.String() == "fast" {
		serviceTier = "priority"
	}
	if serviceTier != "" {
		template, _ = sjson.SetBytes(template, "service_tier", serviceTier)
	}
	template, _ = sjson.SetBytes(template, "stream", true)
	template, _ = sjson.SetBytes(template, "store", false)
	template, _ = sjson.SetBytes(template, "include", []string{"reasoning.encrypted_content"})
	// Structured output is independent of the canonical thinking configuration.
	if format := rootResult.Get("output_config.format"); format.IsObject() && format.Get("type").String() == "json_schema" && format.Get("schema").IsObject() {
		name := format.Get("name").String()
		if name == "" {
			name = "cli_proxy_structured_output"
		}
		translated := []byte(`{"type":"json_schema","name":"","strict":true,"schema":{}}`)
		translated, _ = sjson.SetBytes(translated, "name", name)
		strict := format.Get("strict")
		strictEnabled := strict.Type != gjson.False
		if (!strict.Exists() || strict.Type == gjson.Null) && codexSchemaMissesRequired(format.Get("schema")) {
			strictEnabled = false
		}
		translated, _ = sjson.SetBytes(translated, "strict", strictEnabled)
		translated, _ = sjson.SetRawBytes(translated, "schema", []byte(format.Get("schema").Raw))
		template, _ = sjson.SetRawBytes(template, "text.format", translated)
	}

	return translatorcommon.SetRawArrayItems(template, "input", inputItems)
}

func appendClaudeSystem(inputItems [][]byte, rootResult gjson.Result) [][]byte {
	// Process system messages and convert them to input content format.
	systemsResult := rootResult.Get("system")
	if systemsResult.Exists() {
		contentItems := make([][]byte, 0, 2)

		appendSystemText := func(text string) {
			if text == "" || strings.HasPrefix(text, "x-anthropic-billing-header: ") {
				return
			}

			part, _ := sjson.SetBytes([]byte(`{"type":"input_text"}`), "text", text)
			contentItems = append(contentItems, part)
		}

		if systemsResult.Type == gjson.String {
			appendSystemText(systemsResult.String())
		} else if systemsResult.IsArray() {
			systemResults := systemsResult.Array()
			for i := 0; i < len(systemResults); i++ {
				systemResult := systemResults[i]
				if systemResult.Get("type").String() == "text" {
					appendSystemText(systemResult.Get("text").String())
				}
			}
		}

		if len(contentItems) > 0 {
			message := translatorcommon.SetRawArrayItems([]byte(`{"type":"message","role":"developer","content":[]}`), "content", contentItems)
			inputItems = append(inputItems, message)
		}
	}
	return inputItems
}

func appendClaudeMessages(inputItems [][]byte, rootResult gjson.Result, rawJSON []byte, preserveEmptyThinking bool) [][]byte {
	// Process messages and transform their contents to appropriate formats.
	messagesResult := rootResult.Get("messages")
	if messagesResult.IsArray() {
		messageResults := messagesResult.Array()
		var pendingToolUseIDs []string
		var pendingReminders [][]byte
		flushReminders := func() {
			inputItems = append(inputItems, pendingReminders...)
			pendingReminders = nil
		}

		for i := 0; i < len(messageResults); i++ {
			messageResult := messageResults[i]
			messageRole := messageResult.Get("role").String()
			if messageRole == "system" {
				if text, ok := translatorcommon.ClaudeMessageSystemReminderText(messageResult.Get("content")); ok {
					reminder := []byte(`{"type":"message","role":"user","content":[{"type":"input_text","text":""}]}`)
					reminder, _ = sjson.SetBytes(reminder, "content.0.text", text)
					pendingReminders = append(pendingReminders, reminder)
					if len(pendingToolUseIDs) == 0 {
						flushReminders()
					}
				}
				continue
			}
			previousToolUseIDs := pendingToolUseIDs
			pendingToolUseIDs = nil

			contentItems := make([][]byte, 0, 4)

			flushMessage := func() {
				if len(contentItems) > 0 {
					message, _ := sjson.SetBytes([]byte(`{"type":"message","role":"","content":[]}`), "role", messageRole)
					message = translatorcommon.SetRawArrayItems(message, "content", contentItems)
					inputItems = append(inputItems, message)
					contentItems = contentItems[:0]
				}
			}

			appendTextContent := func(text string) {
				partType := "input_text"
				if messageRole == "assistant" {
					partType = "output_text"
				}
				part, _ := sjson.SetBytes([]byte(`{}`), "type", partType)
				part, _ = sjson.SetBytes(part, "text", text)
				contentItems = append(contentItems, part)
			}

			appendImageContent := func(dataURL string) {
				part, _ := sjson.SetBytes([]byte(`{"type":"input_image"}`), "image_url", dataURL)
				contentItems = append(contentItems, part)
			}

			messageContentsResult := messageResult.Get("content")
			if messageContentsResult.IsArray() {
				messageContentResults := messageContentsResult.Array()
				aligned := false
				if messageRole == "user" {
					messageContentResults, aligned = alignCodexClaudeToolResults(messageContentResults, previousToolUseIDs)
				}
				if !aligned {
					flushReminders()
				}
				for j := 0; j < len(messageContentResults); j++ {
					messageContentResult := messageContentResults[j]
					contentType := messageContentResult.Get("type").String()
					if contentType != "tool_result" && len(pendingReminders) > 0 {
						flushMessage()
						flushReminders()
					}

					switch contentType {
					case "thinking":
						if messageRole != "assistant" {
							continue
						}
						rawSignature := messageContentResult.Get("signature")
						signature, ok := sigcompat.CompatibleSignatureForProvider(sigcompat.SignatureProviderGPT, rawSignature.String())
						if !ok {
							if !preserveEmptyThinking || (rawSignature.Exists() && rawSignature.Type != gjson.String) || strings.TrimSpace(rawSignature.String()) != "" {
								continue
							}
							signature = rawSignature.String()
						}
						flushMessage()
						reasoning := []byte(`{"type":"reasoning","summary":[],"content":null}`)
						reasoning, _ = sjson.SetBytes(reasoning, "encrypted_content", signature)
						inputItems = append(inputItems, reasoning)
					case "text":
						appendTextContent(messageContentResult.Get("text").String())
					case "image":
						sourceResult := messageContentResult.Get("source")
						if sourceResult.Exists() {
							data := sourceResult.Get("data").String()
							if data == "" {
								data = sourceResult.Get("base64").String()
							}
							if data != "" {
								mediaType := sourceResult.Get("media_type").String()
								if mediaType == "" {
									mediaType = sourceResult.Get("mime_type").String()
								}
								if mediaType == "" {
									mediaType = "application/octet-stream"
								}
								dataURL := fmt.Sprintf("data:%s;base64,%s", mediaType, data)
								appendImageContent(dataURL)
							}
						}
					case "document":
						source := messageContentResult.Get("source")
						if source.Get("type").String() != "base64" || !strings.EqualFold(strings.TrimSpace(source.Get("media_type").String()), "application/pdf") {
							continue
						}
						data := source.Get("data")
						if data.Type != gjson.String || data.Str == "" {
							data = source.Get("base64")
						}
						if data.Type != gjson.String || data.Str == "" {
							continue
						}
						file := []byte(`{"type":"input_file","filename":"document.pdf","file_data":""}`)
						file, _ = sjson.SetBytes(file, "file_data", "data:application/pdf;base64,"+data.Str)
						contentItems = append(contentItems, file)
					case "tool_use":
						flushMessage()
						if messageRole == "assistant" {
							pendingToolUseIDs = append(pendingToolUseIDs, messageContentResult.Get("id").String())
						}
						functionCallMessage := []byte(`{"type":"function_call"}`)
						functionCallMessage, _ = sjson.SetBytes(functionCallMessage, "call_id", messageContentResult.Get("id").String())
						{
							name := messageContentResult.Get("name").String()
							toolMap := buildReverseMapFromClaudeOriginalToShort(rawJSON)
							if short, ok := toolMap[name]; ok {
								name = short
							} else {
								name = shortenNameIfNeeded(name)
							}
							functionCallMessage, _ = sjson.SetBytes(functionCallMessage, "name", name)
						}
						functionCallMessage, _ = sjson.SetBytes(functionCallMessage, "arguments", messageContentResult.Get("input").Raw)
						inputItems = append(inputItems, functionCallMessage)
					case "tool_result":
						flushMessage()
						functionCallOutputMessage := []byte(`{"type":"function_call_output"}`)
						functionCallOutputMessage, _ = sjson.SetBytes(functionCallOutputMessage, "call_id", messageContentResult.Get("tool_use_id").String())

						contentResult := messageContentResult.Get("content")
						if contentResult.IsArray() {
							contentResults := contentResult.Array()
							toolResultItems := make([][]byte, 0, len(contentResults))
							for k := 0; k < len(contentResults); k++ {
								toolResultContentType := contentResults[k].Get("type").String()
								if toolResultContentType == "image" {
									sourceResult := contentResults[k].Get("source")
									if sourceResult.Exists() {
										data := sourceResult.Get("data").String()
										if data == "" {
											data = sourceResult.Get("base64").String()
										}
										if data != "" {
											mediaType := sourceResult.Get("media_type").String()
											if mediaType == "" {
												mediaType = sourceResult.Get("mime_type").String()
											}
											if mediaType == "" {
												mediaType = "application/octet-stream"
											}
											dataURL := fmt.Sprintf("data:%s;base64,%s", mediaType, data)

											part, _ := sjson.SetBytes([]byte(`{"type":"input_image"}`), "image_url", dataURL)
											toolResultItems = append(toolResultItems, part)
										}
									}
								} else if toolResultContentType == "text" {
									part, _ := sjson.SetBytes([]byte(`{"type":"input_text"}`), "text", contentResults[k].Get("text").String())
									toolResultItems = append(toolResultItems, part)
								}
							}
							if len(toolResultItems) > 0 {
								functionCallOutputMessage, _ = sjson.SetRawBytes(functionCallOutputMessage, "output", []byte(`[]`))
								functionCallOutputMessage = translatorcommon.SetRawArrayItems(functionCallOutputMessage, "output", toolResultItems)
							} else {
								functionCallOutputMessage, _ = sjson.SetBytes(functionCallOutputMessage, "output", messageContentResult.Get("content").String())
							}
						} else {
							functionCallOutputMessage, _ = sjson.SetBytes(functionCallOutputMessage, "output", messageContentResult.Get("content").String())
						}

						inputItems = append(inputItems, functionCallOutputMessage)
					}
				}
				flushMessage()
			} else if messageContentsResult.Type == gjson.String {
				flushReminders()
				appendTextContent(messageContentsResult.String())
				flushMessage()
			}
			flushReminders()
		}
		flushReminders()
	}
	return inputItems
}

func setClaudeTools(template []byte, rootResult gjson.Result) []byte {
	// Convert tools declarations to the expected format for the Codex API.
	toolsResult := rootResult.Get("tools")
	if toolsResult.IsArray() {
		template, _ = sjson.SetRawBytes(template, "tools", []byte(`[]`))
		template, _ = sjson.SetBytes(template, "tool_choice", `auto`)
		toolResults := toolsResult.Array()
		toolItems := make([][]byte, 0, len(toolResults))
		// Build short name map from declared tools
		var names []string
		for i := 0; i < len(toolResults); i++ {
			n := toolResults[i].Get("name").String()
			if n != "" {
				names = append(names, n)
			}
		}
		shortMap := buildShortNameMap(names)
		for i := 0; i < len(toolResults); i++ {
			toolResult := toolResults[i]
			// Special handling: map Claude web search tool to Codex web_search
			if toolResult.Get("type").String() == "web_search_20250305" {
				// Replace the tool content entirely with {"type":"web_search"}
				toolItems = append(toolItems, []byte(`{"type":"web_search"}`))
				continue
			}
			tool := []byte(toolResult.Raw)
			tool, _ = sjson.SetBytes(tool, "type", "function")
			// Apply shortened name if needed
			if v := toolResult.Get("name"); v.Exists() {
				name := v.String()
				if short, ok := shortMap[name]; ok {
					name = short
				} else {
					name = shortenNameIfNeeded(name)
				}
				tool, _ = sjson.SetBytes(tool, "name", name)
			}
			tool, _ = sjson.SetRawBytes(tool, "parameters", []byte(normalizeToolParameters(toolResult.Get("input_schema").Raw)))
			tool, _ = sjson.DeleteBytes(tool, "input_schema")
			tool, _ = sjson.DeleteBytes(tool, "parameters.$schema")
			tool, _ = sjson.DeleteBytes(tool, "cache_control")
			tool, _ = sjson.DeleteBytes(tool, "defer_loading")
			tool, _ = sjson.SetBytes(tool, "strict", false)
			toolItems = append(toolItems, tool)
		}
		template = translatorcommon.SetRawArrayItems(template, "tools", toolItems)
	}
	return template
}

// shortenNameIfNeeded applies a simple shortening rule for a single name.
func shortenNameIfNeeded(name string) string {
	const limit = 64
	if len(name) <= limit {
		return name
	}
	if strings.HasPrefix(name, "mcp__") {
		idx := strings.LastIndex(name, "__")
		if idx > 0 {
			cand := "mcp__" + name[idx+2:]
			if len(cand) > limit {
				return cand[:limit]
			}
			return cand
		}
	}
	return name[:limit]
}

// buildShortNameMap ensures uniqueness of shortened names within a request.
func buildShortNameMap(names []string) map[string]string {
	const limit = 64
	used := map[string]struct{}{}
	m := map[string]string{}

	baseCandidate := func(n string) string {
		if len(n) <= limit {
			return n
		}
		if strings.HasPrefix(n, "mcp__") {
			idx := strings.LastIndex(n, "__")
			if idx > 0 {
				cand := "mcp__" + n[idx+2:]
				if len(cand) > limit {
					cand = cand[:limit]
				}
				return cand
			}
		}
		return n[:limit]
	}

	makeUnique := func(cand string) string {
		if _, ok := used[cand]; !ok {
			return cand
		}
		base := cand
		for i := 1; ; i++ {
			suffix := "_" + strconv.Itoa(i)
			allowed := limit - len(suffix)
			if allowed < 0 {
				allowed = 0
			}
			tmp := base
			if len(tmp) > allowed {
				tmp = tmp[:allowed]
			}
			tmp = tmp + suffix
			if _, ok := used[tmp]; !ok {
				return tmp
			}
		}
	}

	for _, n := range names {
		cand := baseCandidate(n)
		uniq := makeUnique(cand)
		used[uniq] = struct{}{}
		m[n] = uniq
	}
	return m
}

// buildReverseMapFromClaudeOriginalToShort builds original->short map, used to map tool_use names to short.
func buildReverseMapFromClaudeOriginalToShort(original []byte) map[string]string {
	tools := gjson.GetBytes(original, "tools")
	m := map[string]string{}
	if !tools.IsArray() {
		return m
	}
	var names []string
	arr := tools.Array()
	for i := 0; i < len(arr); i++ {
		n := arr[i].Get("name").String()
		if n != "" {
			names = append(names, n)
		}
	}
	if len(names) > 0 {
		m = buildShortNameMap(names)
	}
	return m
}

// normalizeToolParameters ensures object schemas contain at least an empty properties map.
func normalizeToolParameters(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" || !gjson.Valid(raw) {
		return `{"type":"object","properties":{}}`
	}
	result := gjson.Parse(raw)
	schema := []byte(raw)
	schemaType := result.Get("type").String()
	if schemaType == "" {
		schema, _ = sjson.SetBytes(schema, "type", "object")
		schemaType = "object"
	}
	if schemaType == "object" && !result.Get("properties").Exists() {
		schema, _ = sjson.SetRawBytes(schema, "properties", []byte(`{}`))
	}
	return string(schema)
}
