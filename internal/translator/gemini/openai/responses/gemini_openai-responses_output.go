package responses

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	geminicommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (st *geminiToResponsesState) completedEvent(original, translated []byte) []byte {
	response := []byte(`{"id":"","object":"response","created_at":0,"status":"completed","background":false,"error":null}`)
	response, _ = sjson.SetBytes(response, "id", st.ResponseID)
	response, _ = sjson.SetBytes(response, "created_at", st.CreatedAt)
	if raw := pickRequestJSON(original, translated); len(raw) > 0 {
		req := unwrapRequestRoot(gjson.ParseBytes(raw))
		response = echoResponseRequest(response, req, gjson.Result{})
	}

	// Wrap the metadata before attaching any potentially large output.
	completed := fmt.Appendf(nil, `{"type":"response.completed","sequence_number":%d,"response":%s}`, st.nextSequence(), response)
	if output := st.completedOutput(); len(output) > 0 {
		completed, _ = sjson.SetRawBytes(completed, "response.output", output)
	}
	if counts := st.usage.Counts(); counts.Exists() {
		// Set the complete usage object once to avoid copying a large image
		// or text response for every token counter. Missing counts are zero.
		usage := fmt.Appendf(nil, `{"input_tokens":%d,"input_tokens_details":{"cached_tokens":%d},"output_tokens":%d,"output_tokens_details":{"reasoning_tokens":%d},"total_tokens":%d}`,
			translatorcommon.GeminiInputTokens(counts), counts.Get("cachedContentTokenCount").Int(),
			translatorcommon.GeminiOutputTokens(counts), counts.Get("thoughtsTokenCount").Int(),
			counts.Get("totalTokenCount").Int())
		completed, _ = sjson.SetRawBytes(completed, "response.usage", usage)
	}
	return emitEvent("response.completed", completed)
}

// Append already encoded items in output_index order. The output field
// stays absent when the stream only supplied metadata.
func (st *geminiToResponsesState) completedOutput() []byte {
	var output []byte
	for idx := 0; idx < st.NextIndex; idx++ {
		item := st.completedItem(idx)
		if len(item) == 0 {
			continue
		}
		if len(output) == 0 {
			output = make([]byte, 1, len(item)+2)
			output[0] = '['
		} else {
			output = append(output, ',')
		}
		output = append(output, item...)
	}
	if len(output) == 0 {
		return nil
	}
	return append(output, ']')
}

func (st *geminiToResponsesState) completedItem(idx int) []byte {
	if st.images != nil && st.images.items[idx] != nil {
		return st.images.items[idx]
	}
	if st.ReasoningOpened && idx == st.ReasoningIndex {
		item := []byte(`{"id":"","type":"reasoning","encrypted_content":"","summary":[{"type":"summary_text","text":""}]}`)
		item, _ = sjson.SetBytes(item, "id", st.ReasoningItemID)
		item, _ = sjson.SetBytes(item, "encrypted_content", st.ReasoningEnc)
		item, _ = sjson.SetBytes(item, "summary.0.text", st.ReasoningBuf.String())
		return item
	}
	if st.MsgOpened && idx == st.MsgIndex {
		return completedMessage(st.CurrentMsgID, st.TextBuf.String())
	}
	if callID := st.FuncCallIDs[idx]; callID != "" {
		return buildGeminiResponsesToolItem(st.ToolIdentities, st.FuncNames[idx], callID, st.callArguments(idx), "completed", st.callMetadata[idx])
	}
	return nil
}

func completedMessage(id, text string) []byte {
	item := []byte(`{"id":"","type":"message","status":"completed","content":[{"type":"output_text","annotations":[],"logprobs":[],"text":""}],"role":"assistant"}`)
	item, _ = sjson.SetBytes(item, "id", id)
	item, _ = sjson.SetBytes(item, "content.0.text", text)
	return item
}

// The two response forms echo the same fields with the same conversions.
// Only a synchronous response falls back to the provider model version.
func echoResponseRequest(resp []byte, req, fallbackModel gjson.Result) []byte {
	if v := req.Get("instructions"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "instructions", v.String())
	}
	if v := req.Get("max_output_tokens"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "max_output_tokens", v.Int())
	}
	if v := req.Get("max_tool_calls"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "max_tool_calls", v.Int())
	}
	if v := req.Get("model"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "model", v.String())
	} else if v = fallbackModel; v.Exists() {
		resp, _ = sjson.SetBytes(resp, "model", v.String())
	}
	if v := req.Get("parallel_tool_calls"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "parallel_tool_calls", v.Bool())
	}
	if v := req.Get("previous_response_id"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "previous_response_id", v.String())
	}
	if v := req.Get("prompt_cache_key"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "prompt_cache_key", v.String())
	}
	if v := req.Get("reasoning"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "reasoning", v.Value())
	}
	if v := req.Get("safety_identifier"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "safety_identifier", v.String())
	}
	if v := req.Get("service_tier"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "service_tier", v.String())
	}
	if v := req.Get("store"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "store", v.Bool())
	}
	if v := req.Get("temperature"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "temperature", v.Float())
	}
	if v := req.Get("text"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "text", v.Value())
	}
	if v := req.Get("tool_choice"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "tool_choice", v.Value())
	}
	if v := req.Get("tools"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "tools", v.Value())
	}
	if v := req.Get("top_logprobs"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "top_logprobs", v.Int())
	}
	if v := req.Get("top_p"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "top_p", v.Float())
	}
	if v := req.Get("truncation"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "truncation", v.String())
	}
	if v := req.Get("user"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "user", v.Value())
	}
	if v := req.Get("metadata"); v.Exists() {
		resp, _ = sjson.SetBytes(resp, "metadata", v.Value())
	}
	return resp
}

// ConvertGeminiResponseToOpenAIResponsesNonStream aggregates Gemini response JSON into a single OpenAI Responses JSON object.
func ConvertGeminiResponseToOpenAIResponsesNonStream(_ context.Context, modelName string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, _ *any) []byte {
	root := gjson.ParseBytes(rawJSON)
	root = unwrapGeminiResponseRoot(root)
	toolIdentities := geminiResponsesToolIdentities(originalRequestRawJSON, requestRawJSON)

	// Base response scaffold
	resp := []byte(`{"id":"","object":"response","created_at":0,"status":"completed","background":false,"error":null,"incomplete_details":null}`)

	id := geminiResponseID(root)
	resp, _ = sjson.SetBytes(resp, "id", id)

	// created_at: map from createTime if available
	createdAt := time.Now().Unix()
	if v := root.Get("createTime"); v.Exists() {
		if t, errParseCreateTime := time.Parse(time.RFC3339Nano, v.String()); errParseCreateTime == nil {
			createdAt = t.Unix()
		}
	}
	resp, _ = sjson.SetBytes(resp, "created_at", createdAt)

	req := unwrapRequestRoot(gjson.ParseBytes(pickRequestJSON(originalRequestRawJSON, requestRawJSON)))
	resp = echoResponseRequest(resp, req, root.Get("modelVersion"))

	// Build outputs from candidates[0].content.parts
	var reasoningText strings.Builder
	var reasoningEncrypted string
	var messageText strings.Builder
	var haveMessage bool

	haveOutput := false
	ensureOutput := func() {
		if haveOutput {
			return
		}
		resp, _ = sjson.SetRawBytes(resp, "output", []byte("[]"))
		haveOutput = true
	}
	appendOutput := func(itemJSON []byte) {
		ensureOutput()
		resp, _ = sjson.SetRawBytes(resp, "output.-1", itemJSON)
	}

	if parts := root.Get("candidates.0.content.parts"); parts.Exists() && parts.IsArray() {
		var boundary geminiToResponsesState
		parts.ForEach(func(_, p gjson.Result) bool {
			if boundary.ignoreServerTool(p) {
				return true
			}
			if p.Get("thought").Bool() {
				if t := p.Get("text"); t.Exists() {
					reasoningText.WriteString(t.String())
				}
				if sig := geminicommon.PartSignature(p); sig != "" {
					reasoningEncrypted = sig
				}
				return true
			}
			if t := p.Get("text"); t.Exists() && t.String() != "" {
				messageText.WriteString(t.String())
				haveMessage = true
				return true
			}
			if fc := functionPart(p); fc.IsObject() {
				name := fc.Get("name").String()
				args := fc.Get("args")
				callID := fmt.Sprintf("call_%x_%d", time.Now().UnixNano(), atomic.AddUint64(&funcCallIDCounter, 1))
				argsStr := "{}"
				if args.Exists() {
					argsStr = args.Raw
				}
				itemJSON := buildGeminiResponsesToolItem(toolIdentities, name, callID, argsStr, "completed", geminicommon.PartSignature(p))
				appendOutput(itemJSON)
				return true
			}
			return true
		})
	}

	if geminicommon.IsNanoBanana3(modelName) || geminicommon.IsNanoBanana3(root.Get("modelVersion").String()) {
		for _, candidate := range root.Get("candidates").Array() {
			for _, part := range candidate.Get("content.parts").Array() {
				if item := nanoOutputItem(part, id, int(gjson.GetBytes(resp, "output.#").Int())); item != nil {
					appendOutput(item)
				}
			}
		}
	}
	// Reasoning output item
	if reasoningText.Len() > 0 || reasoningEncrypted != "" {
		rid := strings.TrimPrefix(id, "resp_")
		itemJSON := []byte(`{"id":"","type":"reasoning","encrypted_content":""}`)
		itemJSON, _ = sjson.SetBytes(itemJSON, "id", fmt.Sprintf("rs_%s", rid))
		itemJSON, _ = sjson.SetBytes(itemJSON, "encrypted_content", reasoningEncrypted)
		if reasoningText.Len() > 0 {
			summaryJSON := []byte(`{"type":"summary_text","text":""}`)
			summaryJSON, _ = sjson.SetBytes(summaryJSON, "text", reasoningText.String())
			itemJSON, _ = sjson.SetRawBytes(itemJSON, "summary", []byte(`[]`))
			itemJSON, _ = sjson.SetRawBytes(itemJSON, "summary.-1", summaryJSON)
		}
		appendOutput(itemJSON)
	}

	// Assistant message output item
	if haveMessage {
		appendOutput(completedMessage("msg_"+strings.TrimPrefix(id, "resp_")+"_0", messageText.String()))
	}

	// usage mapping
	if um := root.Get("usageMetadata"); um.Exists() {
		// Input includes tool-use prompts; thoughts belong to output.
		input := translatorcommon.GeminiInputTokens(um)
		resp, _ = sjson.SetBytes(resp, "usage.input_tokens", input)
		// cached token details: align with OpenAI "cached_tokens" semantics.
		resp, _ = sjson.SetBytes(resp, "usage.input_tokens_details.cached_tokens", um.Get("cachedContentTokenCount").Int())
		resp, _ = sjson.SetBytes(resp, "usage.output_tokens", translatorcommon.GeminiOutputTokens(um))
		if v := um.Get("thoughtsTokenCount"); v.Exists() {
			resp, _ = sjson.SetBytes(resp, "usage.output_tokens_details.reasoning_tokens", v.Int())
		}
		if v := um.Get("totalTokenCount"); v.Exists() {
			resp, _ = sjson.SetBytes(resp, "usage.total_tokens", v.Int())
		}
	}

	return translatorcommon.EnsureResponsesUsageDetails(resp)
}
