package responses

import (
	"fmt"
	"strings"

	sigcompat "github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const geminiResponsesThoughtSignature = "skip_thought_signature_validator"

// ConvertOpenAIResponsesRequestToGemini converts both streaming and synchronous
// requests to the same Gemini envelope.
func ConvertOpenAIResponsesRequestToGemini(modelName string, inputRawJSON []byte, stream bool) []byte {
	root := gjson.ParseBytes(translatorcommon.BridgeResponsesToolSearch(inputRawJSON))
	out := []byte(`{"contents":[]}`)
	if instructions := root.Get("instructions"); instructions.Exists() {
		system, _ := sjson.SetBytes([]byte(`{"parts":[{"text":""}]}`), "parts.0.text", instructions.String())
		out, _ = sjson.SetRawBytes(out, "systemInstruction", system)
	}
	out = appendResponsesInput(out, root.Get("input"), modelName)

	// Preserve reasoning history while removing a single trailing model prefill.
	if contents := gjson.GetBytes(out, "contents"); contents.IsArray() {
		turns := contents.Array()
		if len(turns) > 0 && shouldStripTrailingOpenAIResponsesModelPrefill(turns[len(turns)-1]) {
			out, _ = sjson.DeleteBytes(out, fmt.Sprintf("contents.%d", len(turns)-1))
		}
	}
	out = appendResponsesTools(out, root)
	out = applyResponsesToolChoice(out, root.Get("tool_choice"))
	out = applyResponsesGenerationConfig(out, root)
	if common.IsNanoBanana3(modelName) {
		out = common.NanoImageRequest(root, out)
		if len(out) == 0 {
			return nil
		}
	}
	return common.AttachDefaultSafetySettings(out, "safetySettings")
}

func appendResponsesInput(out []byte, input gjson.Result, modelName string) []byte {
	if input.Type == gjson.String {
		content, _ := sjson.SetBytes([]byte(`{"role":"user","parts":[{"text":""}]}`), "parts.0.text", input.String())
		out, _ = sjson.SetRawBytes(out, "contents.-1", content)
		return out
	}
	if !input.IsArray() {
		return out
	}
	items := pairResponsesToolHistory(input.Array())
	var callNames map[string]string
	nativeReasoning := sigcompat.SignatureProviderFromModelName(modelName) == sigcompat.SignatureProviderGemini
	nano := common.IsNanoBanana3(modelName)
	for i := 0; i < len(items); i++ {
		item := items[i]
		kind := item.Get("type").String()
		role := item.Get("role").String()
		if kind == "" && role != "" {
			kind = "message"
		}
		switch kind {
		case "message":
			content := item.Get("content")
			if strings.EqualFold(role, "system") {
				out = appendSystemInstruction(out, content)
			} else {
				out = appendResponsesMessage(out, role, content, nano)
			}
		case "function_call", "custom_tool_call":
			out = appendResponsesCall(out, item, kind)
		case "function_call_output", "custom_tool_call_output":
			if callNames == nil {
				callNames = indexResponsesCallNames(items)
			}
			out = appendResponsesCallOutput(out, item, callNames)
		case "reasoning":
			thought := item.Get("summary.0.text").String()
			signature := openAIResponsesGeminiThoughtSignature(item.Get("encrypted_content").String())
			var visible string
			if nativeReasoning && i+1 < len(items) {
				if text, ok := openAIResponsesAssistantVisibleText(items[i+1]); ok {
					visible = text
					i++
				}
			}
			modelContent := buildOpenAIResponsesReasoningModelContent(thought, visible, signature, nativeReasoning)
			out, _ = sjson.SetRawBytes(out, "contents.-1", modelContent)
		}
	}
	return out
}

func appendSystemInstruction(out []byte, content gjson.Result) []byte {
	if !content.Exists() {
		return out
	}
	instruction := []byte(`{"parts":[]}`)
	if previous := gjson.GetBytes(out, "systemInstruction"); previous.Exists() {
		instruction = []byte(previous.Raw)
	}
	appendText := func(text string) {
		part, _ := sjson.SetBytes([]byte(`{"text":""}`), "text", text)
		instruction, _ = sjson.SetRawBytes(instruction, "parts.-1", part)
	}
	if content.IsArray() {
		content.ForEach(func(_, item gjson.Result) bool {
			appendText(item.Get("text").String())
			return true
		})
	} else if content.Type == gjson.String {
		appendText(content.String())
	}
	if gjson.GetBytes(instruction, "parts.#").Int() > 0 {
		out, _ = sjson.SetRawBytes(out, "systemInstruction", instruction)
	}
	return out
}

// An output_text part can switch an otherwise user-authored message to
// model output. Only adjacent parts of the same effective role share a turn.
func appendResponsesMessage(out []byte, role string, content gjson.Result, nano bool) []byte {
	role = strings.ToLower(role)
	switch role {
	case "":
		role = "user"
	case "assistant":
		role = "model"
	}
	if content.Type == gjson.String {
		turn, _ := sjson.SetBytes([]byte(`{"role":"","parts":[{"text":""}]}`), "role", role)
		turn, _ = sjson.SetBytes(turn, "parts.0.text", content.String())
		out, _ = sjson.SetRawBytes(out, "contents.-1", turn)
		return out
	}
	if !content.IsArray() {
		return out
	}
	var currentRole string
	var turn []byte
	flush := func() {
		if len(turn) > 0 {
			out, _ = sjson.SetRawBytes(out, "contents.-1", turn)
			turn = nil
		}
	}
	content.ForEach(func(_, item gjson.Result) bool {
		kind := item.Get("type").String()
		effective := role
		if kind == "output_text" {
			effective = "model"
		}
		if currentRole != effective {
			flush()
			currentRole = effective
		}
		if part := responsesMessagePart(item, kind, nano); len(part) > 0 {
			if turn == nil {
				turn, _ = sjson.SetBytes([]byte(`{"role":"","parts":[]}`), "role", currentRole)
			}
			turn, _ = sjson.SetRawBytes(turn, "parts.-1", part)
		}
		return true
	})
	flush()
	return out
}

func responsesMessagePart(item gjson.Result, kind string, nano bool) []byte {
	switch kind {
	case "", "input_text", "output_text":
		if text := item.Get("text"); text.Exists() {
			part, _ := sjson.SetBytes([]byte(`{"text":""}`), "text", text.String())
			return part
		}
	case "input_image":
		if nano {
			return common.NanoImagePart(item)
		}
		imageURL := item.Get("image_url").String()
		if imageURL == "" {
			imageURL = item.Get("url").String()
		}
		raw, ok := strings.CutPrefix(imageURL, "data:")
		if !ok {
			return nil
		}
		mime, data, encoded := strings.Cut(raw, ";base64,")
		if !encoded {
			mime, data, _ = strings.Cut(raw, ",")
		}
		if mime == "" {
			mime = "application/octet-stream"
		}
		return inlineMediaPart(mime, data)
	case "input_audio":
		return inlineMediaPart(responsesAudioMIME(item.Get("format").String()), item.Get("data").String())
	}
	return nil
}

func inlineMediaPart(mime, data string) []byte {
	if data == "" {
		return nil
	}
	part := []byte(`{"inline_data":{"mime_type":"","data":""}}`)
	part, _ = sjson.SetBytes(part, "inline_data.mime_type", mime)
	part, _ = sjson.SetBytes(part, "inline_data.data", data)
	return part
}

func responsesAudioMIME(format string) string {
	switch format {
	case "mp3":
		return "audio/mpeg"
	case "", "wav":
		return "audio/wav"
	case "pcm16":
		return "audio/pcm"
	case "g711_ulaw", "g711_alaw":
		return "audio/basic"
	default:
		return "audio/" + format
	}
}

func applyResponsesGenerationConfig(out []byte, root gjson.Result) []byte {
	// Preserve the order of the original path updates, even for histories
	// that contain a partially encoded function argument.
	if tokens := root.Get("max_output_tokens"); tokens.Exists() {
		generation, _ := sjson.SetBytes([]byte(`{"maxOutputTokens":0}`), "maxOutputTokens", tokens.Int())
		out, _ = sjson.SetRawBytes(out, "generationConfig", generation)
	}
	ensureConfig := func() {
		if !gjson.GetBytes(out, "generationConfig").Exists() {
			out, _ = sjson.SetRawBytes(out, "generationConfig", []byte(`{}`))
		}
	}
	if temperature := root.Get("temperature"); temperature.Exists() {
		ensureConfig()
		out, _ = sjson.SetBytes(out, "generationConfig.temperature", temperature.Float())
	}
	if topP := root.Get("top_p"); topP.Exists() {
		ensureConfig()
		out, _ = sjson.SetBytes(out, "generationConfig.topP", topP.Float())
	}
	if stop := root.Get("stop_sequences"); stop.IsArray() {
		ensureConfig()
		var sequences []string
		stop.ForEach(func(_, seq gjson.Result) bool {
			sequences = append(sequences, seq.String())
			return true
		})
		out, _ = sjson.SetBytes(out, "generationConfig.stopSequences", sequences)
	}
	// Model capability checks remain in ApplyThinking.
	effort := strings.ToLower(strings.TrimSpace(root.Get("reasoning.effort").String()))
	switch effort {
	case "":
	case "auto":
		out, _ = sjson.SetBytes(out, "generationConfig.thinkingConfig.thinkingBudget", -1)
	default:
		out, _ = sjson.SetBytes(out, "generationConfig.thinkingConfig.thinkingLevel", effort)
	}
	return out
}

func shouldStripTrailingOpenAIResponsesModelPrefill(lastContent gjson.Result) bool {
	if lastContent.Get("role").String() != "model" {
		return false
	}
	parts := lastContent.Get("parts")
	if !parts.IsArray() {
		return false
	}
	for _, part := range parts.Array() {
		if part.Get("thought").Bool() {
			return false
		}
	}
	return true
}

func openAIResponsesAssistantVisibleText(item gjson.Result) (string, bool) {
	itemType := item.Get("type").String()
	itemRole := item.Get("role").String()
	if itemType == "" && itemRole != "" {
		itemType = "message"
	}
	if itemType != "message" {
		return "", false
	}

	content := item.Get("content")
	if !content.Exists() {
		return "", false
	}
	if content.Type == gjson.String {
		switch strings.ToLower(strings.TrimSpace(itemRole)) {
		case "assistant", "model":
			return content.String(), true
		default:
			return "", false
		}
	}
	if !content.IsArray() {
		return "", false
	}

	var textParts []string
	hasOutputText := false
	content.ForEach(func(_, contentItem gjson.Result) bool {
		contentType := contentItem.Get("type").String()
		if contentType == "" {
			contentType = "input_text"
		}
		if contentType != "output_text" {
			return true
		}
		hasOutputText = true
		textParts = append(textParts, contentItem.Get("text").String())
		return true
	})
	if !hasOutputText {
		return "", false
	}
	// output_text marks model-visible content even when message.role is "user".
	return strings.Join(textParts, "\n"), true
}

func buildOpenAIResponsesReasoningModelContent(thoughtText, visibleText, signature string, useGeminiNativeReasoningLayout bool) []byte {
	modelContent := []byte(`{"role":"model","parts":[]}`)
	if useGeminiNativeReasoningLayout {
		thought := []byte(`{"text":"","thought":true}`)
		thought, _ = sjson.SetBytes(thought, "text", thoughtText)
		modelContent, _ = sjson.SetRawBytes(modelContent, "parts.-1", thought)

		visible := []byte(`{"text":"","thoughtSignature":""}`)
		visible, _ = sjson.SetBytes(visible, "text", visibleText)
		visible, _ = sjson.SetBytes(visible, "thoughtSignature", signature)
		modelContent, _ = sjson.SetRawBytes(modelContent, "parts.-1", visible)
		return modelContent
	}

	thought := []byte(`{"text":"","thoughtSignature":"","thought":true}`)
	thought, _ = sjson.SetBytes(thought, "text", thoughtText)
	thought, _ = sjson.SetBytes(thought, "thoughtSignature", signature)
	modelContent, _ = sjson.SetRawBytes(modelContent, "parts.-1", thought)
	return modelContent
}

func openAIResponsesGeminiThoughtSignature(rawSignature string) string {
	return sigcompat.GeminiReplaySignatureOrBypass(rawSignature, sigcompat.SignatureBlockKindGeminiModelPart)
}
