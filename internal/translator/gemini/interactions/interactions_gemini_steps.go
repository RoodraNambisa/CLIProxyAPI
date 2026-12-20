package interactions

import (
	"fmt"
	"strings"
	"time"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func appendInteractionsStepContent(out []byte, role string, item gjson.Result, thought bool) []byte {
	content := item.Get("content")
	if !content.Exists() {
		return out
	}
	contentObj := []byte(`{"role":"","parts":[]}`)
	contentObj, _ = sjson.SetBytes(contentObj, "role", role)
	if content.IsArray() {
		content.ForEach(func(_, part gjson.Result) bool {
			if partJSON := interactionsContentPartToGeminiPart(part, thought); len(partJSON) > 0 {
				contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", partJSON)
			}
			return true
		})
	} else if content.IsObject() {
		if partJSON := interactionsContentPartToGeminiPart(content, thought); len(partJSON) > 0 {
			contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", partJSON)
		}
	} else if content.Type == gjson.String {
		contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", geminiTextPartJSON(content.String(), thought))
	}
	if gjson.GetBytes(contentObj, "parts.#").Int() == 0 {
		return out
	}
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func appendInteractionsFunctionCall(out []byte, item gjson.Result) []byte {
	part := []byte(`{"functionCall":{"name":"","args":{}}}`)
	part, _ = sjson.SetBytes(part, "functionCall.name", item.Get("name").String())
	if callID := item.Get("call_id"); callID.Exists() {
		part, _ = sjson.SetBytes(part, "functionCall.id", callID.String())
	} else if id := item.Get("id"); id.Exists() {
		part, _ = sjson.SetBytes(part, "functionCall.id", id.String())
	}
	if args := item.Get("arguments"); args.Exists() {
		part, _ = sjson.SetRawBytes(part, "functionCall.args", []byte(args.Raw))
	}
	contentObj := []byte(`{"role":"model","parts":[]}`)
	contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", part)
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func appendInteractionsFunctionResult(out []byte, item gjson.Result) []byte {
	part := interactionsFunctionResponseStepToGeminiPart(item)
	contentObj := []byte(`{"role":"user","parts":[]}`)
	contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", part)
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func appendGeminiTextContent(out []byte, role, text string) []byte {
	contentObj := []byte(`{"role":"","parts":[{"text":""}]}`)
	contentObj, _ = sjson.SetBytes(contentObj, "role", role)
	contentObj, _ = sjson.SetBytes(contentObj, "parts.0.text", text)
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func setInteractionsUsageFromGemini(out []byte, path string, usage gjson.Result) []byte {
	if !usage.Exists() {
		return out
	}
	out, _ = sjson.SetBytes(out, path+".input_tokens", usage.Get("promptTokenCount").Int())
	out, _ = sjson.SetBytes(out, path+".output_tokens", usage.Get("candidatesTokenCount").Int())
	if tool := firstExistingPath(usage, []string{"toolUsePromptTokenCount", "tool_use_prompt_token_count"}); tool.Exists() {
		out, _ = sjson.SetBytes(out, path+".tool_use_tokens", tool.Int())
	}
	if reasoning := usage.Get("thoughtsTokenCount"); reasoning.Exists() {
		out, _ = sjson.SetBytes(out, path+".reasoning_tokens", reasoning.Int())
	}
	out, _ = sjson.SetBytes(out, path+".total_tokens", interactionsGeminiTotal(usage))
	if cached := usage.Get("cachedContentTokenCount"); cached.Exists() {
		out, _ = sjson.SetBytes(out, path+".cached_tokens", cached.Int())
	} else if cached := usage.Get("cached_content_token_count"); cached.Exists() {
		out, _ = sjson.SetBytes(out, path+".cached_tokens", cached.Int())
	}
	return copyUsageModalities(out, path, usage, false)
}

func interactionsGeminiTotal(usage gjson.Result) int64 {
	if total := usage.Get("totalTokenCount"); total.Exists() {
		return total.Int()
	}
	return translatorcommon.SumPositiveTokenCounts(translatorcommon.GeminiInputTokens(usage), translatorcommon.GeminiOutputTokens(usage))
}

func setInteractionsStreamUsageFromGemini(out []byte, path string, usage gjson.Result) []byte {
	inputTokens := usage.Get("promptTokenCount").Int()
	outputTokens := usage.Get("candidatesTokenCount").Int()
	totalTokens := interactionsGeminiTotal(usage)
	thoughtTokens := usage.Get("thoughtsTokenCount").Int()
	cachedTokens := usage.Get("cachedContentTokenCount").Int()
	out, _ = sjson.SetBytes(out, path+".total_tokens", totalTokens)
	out, _ = sjson.SetBytes(out, path+".total_input_tokens", inputTokens)
	out, _ = sjson.SetRawBytes(out, path+".input_tokens_by_modality", []byte(fmt.Sprintf(`[{"modality":"text","tokens":%d}]`, inputTokens)))
	out, _ = sjson.SetBytes(out, path+".total_cached_tokens", cachedTokens)
	out, _ = sjson.SetBytes(out, path+".total_output_tokens", outputTokens)
	out, _ = sjson.SetBytes(out, path+".total_tool_use_tokens", firstExistingPath(usage, []string{"toolUsePromptTokenCount", "tool_use_prompt_token_count"}).Int())
	out, _ = sjson.SetBytes(out, path+".total_thought_tokens", thoughtTokens)
	return copyUsageModalities(out, path, usage, false)
}

func appendInteractionsStepStart(out [][]byte, st *StreamState, stepType string, part gjson.Result) [][]byte {
	st.StepID = fmt.Sprintf("step_%d", time.Now().UnixNano())
	st.ActiveStepIndex = st.StepIndex
	st.StepIndex++
	st.ActiveStepType = stepType
	st.ActiveStepOpen = true
	stepStart := []byte(`{"index":0,"step":{"type":""},"event_type":"step.start"}`)
	stepStart, _ = sjson.SetBytes(stepStart, "index", st.ActiveStepIndex)
	stepStart, _ = sjson.SetBytes(stepStart, "step.type", stepType)
	if stepType == "function_call" {
		id := interactionsFunctionPartID(part)
		if id == "" {
			id = st.StepID
		}
		stepStart, _ = sjson.SetBytes(stepStart, "step.id", id)
		stepStart, _ = sjson.SetBytes(stepStart, "step.name", part.Get("name").String())
		stepStart, _ = sjson.SetRawBytes(stepStart, "step.arguments", []byte(`{}`))
	}
	return append(out, translatorcommon.SSEEventData("step.start", stepStart))
}

func appendInteractionsStepStop(out [][]byte, st *StreamState) [][]byte {
	if !st.ActiveStepOpen {
		return out
	}
	stepStop := []byte(`{"index":0,"event_type":"step.stop"}`)
	stepStop, _ = sjson.SetBytes(stepStop, "index", st.ActiveStepIndex)
	out = append(out, translatorcommon.SSEEventData("step.stop", stepStop))
	st.ActiveStepOpen = false
	st.ActiveStepType = ""
	return out
}

func ensureInteractionsStep(out [][]byte, st *StreamState, stepType string, part gjson.Result) [][]byte {
	if st.ActiveStepOpen && st.ActiveStepType == stepType {
		return out
	}
	out = appendInteractionsStepStop(out, st)
	return appendInteractionsStepStart(out, st, stepType, part)
}

func appendGeminiPartToInteractionsStream(out [][]byte, st *StreamState, part gjson.Result) [][]byte {
	if text := part.Get("text"); text.Exists() && text.String() != "" {
		if part.Get("thought").Bool() {
			out = ensureInteractionsStep(out, st, "thought", gjson.Result{})
			delta := []byte(`{"index":0,"delta":{"content":{"text":"","type":"text"},"type":"thought_summary"},"event_type":"step.delta"}`)
			delta, _ = sjson.SetBytes(delta, "index", st.ActiveStepIndex)
			delta, _ = sjson.SetBytes(delta, "delta.content.text", text.String())
			out = append(out, translatorcommon.SSEEventData("step.delta", delta))
			return appendInteractionsThoughtSignature(out, st, part)
		}
		out = ensureInteractionsStep(out, st, "model_output", gjson.Result{})
		delta := []byte(`{"index":0,"delta":{"text":"","type":"text"},"event_type":"step.delta"}`)
		delta, _ = sjson.SetBytes(delta, "index", st.ActiveStepIndex)
		delta, _ = sjson.SetBytes(delta, "delta.text", text.String())
		return append(out, translatorcommon.SSEEventData("step.delta", delta))
	}
	if part.Get("inlineData").IsObject() || part.Get("inline_data").IsObject() {
		if media := geminiPartToInteractionsContent(part); len(media) > 0 {
			out = ensureInteractionsStep(out, st, "model_output", gjson.Result{})
			delta, _ := sjson.SetBytes([]byte(`{"event_type":"step.delta"}`), "index", st.ActiveStepIndex)
			delta, _ = sjson.SetRawBytes(delta, "delta", media)
			return append(out, translatorcommon.SSEEventData("step.delta", delta))
		}
	}
	if fc := part.Get("functionCall"); fc.Exists() {
		out = appendInteractionsThoughtSignature(out, st, part)
		out = ensureInteractionsStep(out, st, "function_call", fc)
		delta := []byte(`{"index":0,"delta":{"arguments":"","type":"arguments_delta"},"event_type":"step.delta"}`)
		delta, _ = sjson.SetBytes(delta, "index", st.ActiveStepIndex)
		arguments := `{}`
		if args := fc.Get("args"); args.Exists() {
			arguments = args.Raw
		}
		delta, _ = sjson.SetBytes(delta, "delta.arguments", arguments)
		out = append(out, translatorcommon.SSEEventData("step.delta", delta))
		return appendInteractionsStepStop(out, st)
	}
	if fr := part.Get("functionResponse"); fr.Exists() {
		out = ensureInteractionsStep(out, st, "function_result", fr)
		delta := []byte(`{"index":0,"delta":{"type":"function_result","name":"","result":{}},"event_type":"step.delta"}`)
		delta, _ = sjson.SetBytes(delta, "index", st.ActiveStepIndex)
		delta, _ = sjson.SetBytes(delta, "delta.name", fr.Get("name").String())
		if id := interactionsFunctionPartID(fr); id != "" {
			delta, _ = sjson.SetBytes(delta, "delta.call_id", id)
		}
		delta = setInteractionsFunctionResult(delta, "delta.result", fr)
		out = append(out, translatorcommon.SSEEventData("step.delta", delta))
		return appendInteractionsStepStop(out, st)
	}
	return out
}

func appendInteractionsThoughtSignature(out [][]byte, st *StreamState, part gjson.Result) [][]byte {
	if signature := interactionsThoughtSignature(part); signature != "" {
		out = ensureInteractionsStep(out, st, "thought", gjson.Result{})
		signatureDelta := []byte(`{"index":0,"delta":{"signature":"","type":"thought_signature"},"event_type":"step.delta"}`)
		signatureDelta, _ = sjson.SetBytes(signatureDelta, "index", st.ActiveStepIndex)
		signatureDelta, _ = sjson.SetBytes(signatureDelta, "delta.signature", signature)
		return append(out, translatorcommon.SSEEventData("step.delta", signatureDelta))
	}
	return out
}

func interactionsFunctionPartID(part gjson.Result) string {
	if id := part.Get("id"); id.Exists() {
		return id.String()
	}
	if callID := part.Get("call_id"); callID.Exists() {
		return callID.String()
	}
	return ""
}

func interactionsThoughtSignature(part gjson.Result) string {
	for _, path := range []string{"thoughtSignature", "thought_signature", "extra_content.google.thought_signature"} {
		if signature := strings.TrimSpace(part.Get(path).String()); signature != "" {
			return signature
		}
	}
	return ""
}

func geminiPartToInteractionsStep(part gjson.Result) []byte {
	if fc := part.Get("functionCall"); fc.Exists() {
		step := []byte(`{"type":"function_call","name":"","arguments":{}}`)
		step, _ = sjson.SetBytes(step, "name", fc.Get("name").String())
		if id := fc.Get("id"); id.Exists() {
			step, _ = sjson.SetBytes(step, "call_id", id.String())
		} else if callID := fc.Get("call_id"); callID.Exists() {
			step, _ = sjson.SetBytes(step, "call_id", callID.String())
		}
		if args := fc.Get("args"); args.Exists() {
			step, _ = sjson.SetRawBytes(step, "arguments", []byte(args.Raw))
		}
		return step
	}
	if fr := part.Get("functionResponse"); fr.Exists() {
		step := []byte(`{"type":"function_result","name":"","result":{}}`)
		step, _ = sjson.SetBytes(step, "name", fr.Get("name").String())
		if id := fr.Get("id"); id.Exists() {
			step, _ = sjson.SetBytes(step, "call_id", id.String())
		} else if callID := fr.Get("call_id"); callID.Exists() {
			step, _ = sjson.SetBytes(step, "call_id", callID.String())
		}
		step = setInteractionsFunctionResult(step, "result", fr)
		return step
	}
	if text := part.Get("text"); text.Exists() {
		step := []byte(`{"type":"model_output","content":[]}`)
		if part.Get("thought").Bool() {
			step, _ = sjson.SetBytes(step, "type", "thought")
		}
		item := []byte(`{"text":""}`)
		item, _ = sjson.SetBytes(item, "text", text.String())
		step, _ = sjson.SetRawBytes(step, "content.-1", item)
		return step
	}
	if media := geminiPartToInteractionsContent(part); len(media) > 0 {
		return translatorcommon.SetRawArrayItems([]byte(`{"type":"model_output","content":[]}`), "content", [][]byte{media})
	}
	return nil
}
