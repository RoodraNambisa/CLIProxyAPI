// Package claude provides request translation functionality for Claude API.
// It handles parsing and transforming Claude API requests into the internal client format,
// extracting model information, system instructions, message contents, and tool declarations.
// The package also performs JSON data cleaning and transformation to ensure compatibility
// between Claude API format and the internal client's expected format.
package claude

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/translator"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const geminiClaudeThoughtSignature = "skip_thought_signature_validator"

// ConvertClaudeRequestToGemini parses a Claude API request and returns a complete
// Gemini request body (as JSON bytes) ready to be sent via SendRawMessageStream.
// All JSON transformations are performed using gjson/sjson.
//
// Parameters:
//   - modelName: The name of the model.
//   - rawJSON: The raw JSON request from the Claude API.
//   - stream: A boolean indicating if the request is for a streaming response.
//
// Returns:
//   - []byte: The transformed request in Gemini format.
func ConvertClaudeRequestToGemini(modelName string, inputRawJSON []byte, stream bool) []byte {
	return convertClaudeRequestToGemini(modelName, inputRawJSON, stream, false)
}

// ConvertClaudeRequestToGeminiWithCompat retains assistant thinking and opaque
// signatures for explicitly configured compatibility endpoints.
func ConvertClaudeRequestToGeminiWithCompat(modelName string, inputRawJSON []byte, stream bool) []byte {
	return convertClaudeRequestToGemini(modelName, inputRawJSON, stream, true)
}

func convertClaudeRequestToGemini(modelName string, inputRawJSON []byte, _ bool, preserveThinking bool) []byte {
	return translateRequest(modelName, inputRawJSON, false, translator.RequestOptions{PreserveThinking: preserveThinking})
}

func translateRequest(modelName string, inputRawJSON []byte, stream bool, options translator.RequestOptions) []byte {
	preserveThinking := options.PreserveThinking
	rawJSON := inputRawJSON
	// Build output Gemini request JSON
	out := []byte(`{"contents":[]}`)
	out, _ = sjson.SetBytes(out, "model", modelName)

	// system instruction
	if systemResult := gjson.GetBytes(rawJSON, "system"); systemResult.IsArray() {
		systemInstruction := []byte(`{"role":"user","parts":[]}`)
		hasSystemParts := false
		systemResult.ForEach(func(_, systemPromptResult gjson.Result) bool {
			if systemPromptResult.Get("type").String() == "text" {
				textResult := systemPromptResult.Get("text")
				if textResult.Type == gjson.String {
					part := []byte(`{"text":""}`)
					part, _ = sjson.SetBytes(part, "text", textResult.String())
					systemInstruction, _ = sjson.SetRawBytes(systemInstruction, "parts.-1", part)
					hasSystemParts = true
				}
			}
			return true
		})
		if hasSystemParts {
			out, _ = sjson.SetRawBytes(out, "system_instruction", systemInstruction)
		}
	} else if systemResult.Type == gjson.String {
		out, _ = sjson.SetBytes(out, "system_instruction.parts.-1.text", systemResult.String())
	}

	out = applyClaudeTools(out, rawJSON)
	out = applyClaudeGeneration(out, rawJSON, modelName, options)
	out = common.AttachDefaultSafetySettings(out, "safetySettings")
	return translatorcommon.SetRawArrayItems(out, "contents", claudeGeminiHistory(gjson.GetBytes(rawJSON, "messages"), preserveThinking))
}

func claudeGeminiHistory(messagesResult gjson.Result, preserveThinking bool) [][]byte {
	var contents [][]byte
	if !messagesResult.IsArray() {
		return nil
	}
	messagesResult.ForEach(func(_, messageResult gjson.Result) bool {
		roleResult := messageResult.Get("role")
		if roleResult.Type != gjson.String {
			return true
		}
		role := roleResult.String()
		if role == "assistant" {
			role = "model"
		}

		contentJSON := []byte(`{"role":"","parts":[]}`)
		contentJSON, _ = sjson.SetBytes(contentJSON, "role", role)

		contentsResult := messageResult.Get("content")
		var parts [][]byte
		if contentsResult.IsArray() {
			contentsResult.ForEach(func(_, part gjson.Result) bool {
				if item := claudeToGeminiPart(part, roleResult.String(), preserveThinking); len(item) > 0 {
					parts = append(parts, item)
				}
				return true
			})
		} else if contentsResult.Type == gjson.String {
			part := []byte(`{"text":""}`)
			part, _ = sjson.SetBytes(part, "text", contentsResult.String())
			parts = append(parts, part)
		} else {
			return true
		}
		contents = append(contents, translatorcommon.SetRawArrayItems(contentJSON, "parts", parts))
		return true
	})
	// Avoid an unanswered trailing call without reparsing the full history.
	if n := len(contents); n > 0 {
		last := gjson.ParseBytes(contents[n-1])
		if last.Get("role").String() == "model" && last.Get("parts.#(functionCall)").Exists() {
			contents = contents[:n-1]
		}
	}
	return contents
}

func claudeToGeminiPart(contentResult gjson.Result, role string, preserveThinking bool) []byte {
	switch contentResult.Get("type").String() {
	case "thinking":
		signature := contentResult.Get("signature")
		if !preserveThinking || role != "assistant" || (signature.Exists() && signature.Type != gjson.String) {
			return nil
		}
		part := []byte(`{"text":"","thought":true,"thoughtSignature":""}`)
		part, _ = sjson.SetBytes(part, "text", thinking.GetThinkingText(contentResult))
		part, _ = sjson.SetBytes(part, "thoughtSignature", signature.String())
		return part
	case "text":
		part := []byte(`{"text":""}`)
		part, _ = sjson.SetBytes(part, "text", contentResult.Get("text").String())
		return part

	case "tool_use":
		functionName := contentResult.Get("name").String()
		if toolUseID := contentResult.Get("id").String(); toolUseID != "" {
			if derived := toolNameFromClaudeToolUseID(toolUseID); derived != "" {
				functionName = derived
			}
		}
		functionName = util.SanitizeFunctionName(functionName)
		functionArgs := contentResult.Get("input").String()
		argsResult := gjson.Parse(functionArgs)
		if argsResult.IsObject() && gjson.Valid(functionArgs) {
			part := []byte(`{"thoughtSignature":"","functionCall":{"name":"","args":{}}}`)
			part, _ = sjson.SetBytes(part, "thoughtSignature", geminiClaudeThoughtSignature)
			part, _ = sjson.SetBytes(part, "functionCall.name", functionName)
			part, _ = sjson.SetRawBytes(part, "functionCall.args", []byte(functionArgs))
			return part
		}

	case "tool_result":
		toolCallID := contentResult.Get("tool_use_id").String()
		if toolCallID == "" {
			return nil
		}
		funcName := toolNameFromClaudeToolUseID(toolCallID)
		if funcName == "" {
			funcName = toolCallID
		}
		funcName = util.SanitizeFunctionName(funcName)
		responseData := contentResult.Get("content").Raw
		part := []byte(`{"functionResponse":{"name":"","response":{"result":""}}}`)
		part, _ = sjson.SetBytes(part, "functionResponse.name", funcName)
		part, _ = sjson.SetBytes(part, "functionResponse.response.result", responseData)
		return part

	case "image":
		source := contentResult.Get("source")
		if source.Get("type").String() != "base64" {
			return nil
		}
		mimeType := source.Get("media_type").String()
		data := source.Get("data").String()
		if mimeType == "" || data == "" {
			return nil
		}
		part := []byte(`{"inline_data":{"mime_type":"","data":""}}`)
		part, _ = sjson.SetBytes(part, "inline_data.mime_type", mimeType)
		part, _ = sjson.SetBytes(part, "inline_data.data", data)
		return part
	}
	return nil
}

func applyClaudeTools(out, rawJSON []byte) []byte {
	// tools
	if toolsResult := gjson.GetBytes(rawJSON, "tools"); toolsResult.IsArray() {
		var declarations [][]byte
		toolsResult.ForEach(func(_, toolResult gjson.Result) bool {
			inputSchemaResult := toolResult.Get("input_schema")
			if inputSchemaResult.Exists() && inputSchemaResult.IsObject() {
				inputSchema := util.CleanJSONSchemaForGemini(inputSchemaResult.Raw)
				tool := []byte(toolResult.Raw)
				var err error
				tool, err = sjson.DeleteBytes(tool, "input_schema")
				if err != nil {
					return true
				}
				tool, err = sjson.SetRawBytes(tool, "parametersJsonSchema", []byte(inputSchema))
				if err != nil {
					return true
				}
				tool, _ = sjson.DeleteBytes(tool, "strict")
				tool, _ = sjson.DeleteBytes(tool, "input_examples")
				tool, _ = sjson.DeleteBytes(tool, "type")
				tool, _ = sjson.DeleteBytes(tool, "cache_control")
				tool, _ = sjson.DeleteBytes(tool, "defer_loading")
				tool, _ = sjson.DeleteBytes(tool, "eager_input_streaming")
				tool, _ = sjson.SetBytes(tool, "name", util.SanitizeFunctionName(gjson.GetBytes(tool, "name").String()))
				if gjson.ValidBytes(tool) && gjson.ParseBytes(tool).IsObject() {
					declarations = append(declarations, tool)
				}
			}
			return true
		})
		if len(declarations) > 0 {
			out, _ = sjson.SetRawBytes(out, "tools", []byte(`[{"functionDeclarations":[]}]`))
			out = translatorcommon.SetRawArrayItems(out, "tools.0.functionDeclarations", declarations)
		}
	}
	// tool_choice
	toolChoiceResult := gjson.GetBytes(rawJSON, "tool_choice")
	if toolChoiceResult.Exists() {
		toolChoiceType := ""
		toolChoiceName := ""
		if toolChoiceResult.IsObject() {
			toolChoiceType = toolChoiceResult.Get("type").String()
			toolChoiceName = toolChoiceResult.Get("name").String()
		} else if toolChoiceResult.Type == gjson.String {
			toolChoiceType = toolChoiceResult.String()
		}

		switch toolChoiceType {
		case "auto":
			out, _ = sjson.SetBytes(out, "toolConfig.functionCallingConfig.mode", "AUTO")
		case "none":
			out, _ = sjson.SetBytes(out, "toolConfig.functionCallingConfig.mode", "NONE")
		case "any":
			out, _ = sjson.SetBytes(out, "toolConfig.functionCallingConfig.mode", "ANY")
		case "tool":
			out, _ = sjson.SetBytes(out, "toolConfig.functionCallingConfig.mode", "ANY")
			if toolChoiceName != "" {
				out, _ = sjson.SetBytes(out, "toolConfig.functionCallingConfig.allowedFunctionNames", []string{util.SanitizeFunctionName(toolChoiceName)})
			}
		}
	}
	return out
}

func applyClaudeGeneration(out, rawJSON []byte, modelName string, options translator.RequestOptions) []byte {
	// Map Anthropic thinking -> Gemini thinking config when enabled
	// Translator only does format conversion, ApplyThinking handles model capability validation.
	if t := gjson.GetBytes(rawJSON, "thinking"); t.Exists() && t.IsObject() {
		switch t.Get("type").String() {
		case "enabled":
			if b := t.Get("budget_tokens"); b.Exists() && b.Type == gjson.Number {
				budget := int(b.Int())
				out, _ = sjson.SetBytes(out, "generationConfig.thinkingConfig.thinkingBudget", budget)
			}
		case "adaptive", "auto":
			// For adaptive thinking:
			// - If output_config.effort is explicitly present, pass through as thinkingLevel.
			// - Otherwise, treat it as "enabled with target-model maximum" and emit thinkingBudget=max.
			// ApplyThinking handles clamping to target model's supported levels.
			effort := ""
			if v := gjson.GetBytes(rawJSON, "output_config.effort"); v.Exists() && v.Type == gjson.String {
				effort = strings.ToLower(strings.TrimSpace(v.String()))
			}
			if effort != "" {
				out, _ = sjson.SetBytes(out, "generationConfig.thinkingConfig.thinkingLevel", effort)
			} else {
				maxBudget := 0
				if mi := options.Model(modelName, "gemini"); mi != nil && mi.Thinking != nil {
					maxBudget = mi.Thinking.Max
				}
				if maxBudget > 0 {
					out, _ = sjson.SetBytes(out, "generationConfig.thinkingConfig.thinkingBudget", maxBudget)
				} else {
					out, _ = sjson.SetBytes(out, "generationConfig.thinkingConfig.thinkingLevel", "high")
				}
			}
		}
	}
	if v := gjson.GetBytes(rawJSON, "temperature"); v.Exists() && v.Type == gjson.Number {
		out, _ = sjson.SetBytes(out, "generationConfig.temperature", v.Num)
	}
	if v := gjson.GetBytes(rawJSON, "top_p"); v.Exists() && v.Type == gjson.Number {
		out, _ = sjson.SetBytes(out, "generationConfig.topP", v.Num)
	}
	if v := gjson.GetBytes(rawJSON, "top_k"); v.Exists() && v.Type == gjson.Number {
		out, _ = sjson.SetBytes(out, "generationConfig.topK", v.Num)
	}
	return out
}

func toolNameFromClaudeToolUseID(toolUseID string) string {
	parts := strings.Split(toolUseID, "-")
	if len(parts) <= 1 {
		return ""
	}
	return strings.Join(parts[0:len(parts)-1], "-")
}
