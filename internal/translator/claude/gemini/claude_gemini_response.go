// Package gemini provides response translation functionality for Claude Code to Gemini API compatibility.
// This package handles the conversion of Claude Code API responses into Gemini-compatible
// JSON format, transforming streaming events and non-streaming responses into the format
// expected by Gemini API clients. It supports both streaming and non-streaming modes,
// handling text content, tool calls, and usage metadata appropriately.
package gemini

import (
	"bytes"
	"context"
	"strings"
	"time"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var (
	dataTag = []byte("data:")
)

// ConvertAnthropicResponseToGeminiParams holds parameters for response conversion
// It also carries minimal streaming state across calls to assemble tool_use input_json_delta.
// This structure maintains state information needed for proper conversion of streaming responses
// from Claude Code format to Gemini format, particularly for handling tool calls that span
// multiple streaming events.
type ConvertAnthropicResponseToGeminiParams struct {
	Model             string
	CreatedAt         int64
	ResponseID        string
	LastStorageOutput []byte
	IsStreaming       bool

	// Streaming state for tool_use assembly
	// Keyed by content_block index from Claude SSE events
	ToolUseNames map[int]string           // function/tool name per block index
	ToolUseArgs  map[int]*strings.Builder // accumulates partial_json across deltas
	initialInput map[int]string
	usage        translatorcommon.ClaudeUsage
	stopReason   string
}

// One Messages event can contribute a single fragment, a whole tool
// invocation, or the final usage. Only the streaming path encodes deltas.
type claudeGeminiPart struct {
	text    string
	thought bool
	call    []byte
}

func (p claudeGeminiPart) json() []byte {
	if len(p.call) > 0 {
		return p.call
	}
	if p.text == "" {
		return nil
	}
	part := []byte(`{"text":""}`)
	if p.thought {
		part = []byte(`{"thought":true,"text":""}`)
	}
	part, _ = sjson.SetBytes(part, "text", p.text)
	return part
}

func (st *ConvertAnthropicResponseToGeminiParams) startTool(index int, block gjson.Result) {
	if block.Get("type").String() != "tool_use" {
		return
	}
	if st.ToolUseNames == nil {
		st.ToolUseNames = make(map[int]string)
	}
	st.ToolUseNames[index] = block.Get("name").String()
	if input := block.Get("input"); input.IsObject() && input.Raw != "{}" {
		if st.initialInput == nil {
			st.initialInput = make(map[int]string)
		}
		st.initialInput[index] = input.Raw
	}
}

func (st *ConvertAnthropicResponseToGeminiParams) appendInput(index int, delta string) {
	if st.ToolUseArgs == nil {
		st.ToolUseArgs = make(map[int]*strings.Builder)
	}
	if st.ToolUseArgs[index] == nil {
		st.ToolUseArgs[index] = &strings.Builder{}
	}
	st.ToolUseArgs[index].WriteString(delta)
}

func (st *ConvertAnthropicResponseToGeminiParams) finishTool(index int) []byte {
	name, args := st.ToolUseNames[index], st.initialInput[index]
	if b := st.ToolUseArgs[index]; b != nil && b.Len() > 0 {
		args = strings.TrimSpace(b.String())
	}
	delete(st.ToolUseNames, index)
	delete(st.initialInput, index)
	delete(st.ToolUseArgs, index)
	if name == "" && args == "" {
		return nil
	}
	// An interrupted tool payload cannot be executed. Never silently turn
	// truncated JSON into a valid call with empty parameters.
	if args != "" && (!gjson.Valid(args) || !gjson.Parse(args).IsObject()) {
		return nil
	}
	call, _ := sjson.SetBytes([]byte(`{"functionCall":{"name":"","args":{}}}`), "functionCall.name", name)
	if args != "" {
		call, _ = sjson.SetRawBytes(call, "functionCall.args", []byte(args))
	}
	return call
}

func (st *ConvertAnthropicResponseToGeminiParams) observe(kind string, root gjson.Result) claudeGeminiPart {
	switch kind {
	case "message_start":
		if msg := root.Get("message"); msg.Exists() {
			*st = ConvertAnthropicResponseToGeminiParams{Model: msg.Get("model").String(), ResponseID: msg.Get("id").String(), CreatedAt: time.Now().Unix(), IsStreaming: st.IsStreaming}
			st.usage.Merge(msg.Get("usage"))
		}
	case "content_block_start":
		st.startTool(int(root.Get("index").Int()), root.Get("content_block"))
	case "content_block_delta":
		d := root.Get("delta")
		switch d.Get("type").String() {
		case "text_delta":
			return claudeGeminiPart{text: d.Get("text").String()}
		case "thinking_delta":
			return claudeGeminiPart{text: d.Get("thinking").String(), thought: true}
		case "input_json_delta":
			st.appendInput(int(root.Get("index").Int()), d.Get("partial_json").String())
		}
	case "content_block_stop":
		return claudeGeminiPart{call: st.finishTool(int(root.Get("index").Int()))}
	case "message_delta":
		st.usage.Merge(root.Get("usage"))
		if reason := root.Get("delta.stop_reason").String(); reason != "" {
			st.stopReason = reason
		}
	}
	return claudeGeminiPart{}
}

func (st *ConvertAnthropicResponseToGeminiParams) response(model string, parts []byte, final bool) []byte {
	out := []byte(`{"candidates":[{"content":{"role":"model","parts":[]}}],"usageMetadata":{"trafficType":"PROVISIONED_THROUGHPUT"},"modelVersion":"","createTime":"","responseId":""}`)
	out, _ = sjson.SetBytes(out, "modelVersion", model)
	if st.ResponseID != "" {
		out, _ = sjson.SetBytes(out, "responseId", st.ResponseID)
	}
	if st.CreatedAt != 0 {
		out, _ = sjson.SetBytes(out, "createTime", time.Unix(st.CreatedAt, 0).Format(time.RFC3339Nano))
	}
	if !final {
		if len(parts) > 0 {
			out, _ = sjson.SetRawBytes(out, "candidates.0.content.parts.-1", parts)
		}
		return out
	}
	if len(parts) > 0 {
		out, _ = sjson.SetRawBytes(out, "candidates.0.content.parts", parts)
	}
	reason := "STOP"
	if st.stopReason == "max_tokens" {
		reason = "MAX_TOKENS"
	}
	out, _ = sjson.SetBytes(out, "candidates.0.finishReason", reason)
	if st.usage.HasUsage {
		input, output, total := st.usage.Totals()
		out, _ = sjson.SetBytes(out, "usageMetadata.promptTokenCount", input)
		out, _ = sjson.SetBytes(out, "usageMetadata.candidatesTokenCount", output)
		out, _ = sjson.SetBytes(out, "usageMetadata.totalTokenCount", total)
		if st.usage.CacheReadTokens > 0 {
			out, _ = sjson.SetBytes(out, "usageMetadata.cachedContentTokenCount", st.usage.CacheReadTokens)
		}
		if st.usage.HasReasoning {
			out, _ = sjson.SetBytes(out, "usageMetadata.thoughtsTokenCount", st.usage.ReasoningTokens)
		}
	}
	return out
}

// ConvertClaudeResponseToGemini emits complete tools and incremental text.
func ConvertClaudeResponseToGemini(_ context.Context, modelName string, _, _, rawJSON []byte, param *any) [][]byte {
	if *param == nil {
		*param = &ConvertAnthropicResponseToGeminiParams{Model: modelName, IsStreaming: true}
	}
	st := (*param).(*ConvertAnthropicResponseToGeminiParams)
	data, found := bytes.CutPrefix(rawJSON, dataTag)
	if !found {
		return nil
	}
	root := gjson.ParseBytes(bytes.TrimSpace(data))
	kind := root.Get("type").String()
	if kind == "error" {
		message := root.Get("error.message").String()
		if message == "" {
			message = "Unknown error occurred"
		}
		out, _ := sjson.SetBytes([]byte(`{"error":{"code":400,"message":"","status":"INVALID_ARGUMENT"}}`), "error.message", message)
		return [][]byte{out}
	}
	part := st.observe(kind, root)
	payload := part.json()
	if kind != "message_delta" && len(payload) == 0 {
		return nil
	}
	if st.CreatedAt == 0 {
		st.CreatedAt = time.Now().Unix()
	}
	return [][]byte{st.response(st.Model, payload, kind == "message_delta")}
}

// ConvertClaudeResponseToGeminiNonStream coalesces adjacent text in place.
// Tool boundaries and transitions into or out of reasoning flush the buffer.
func ConvertClaudeResponseToGeminiNonStream(_ context.Context, modelName string, _, _, rawJSON []byte, _ *any) []byte {
	st := ConvertAnthropicResponseToGeminiParams{Model: modelName}
	var text strings.Builder
	var thought bool
	parts := []byte{'['}
	appendPart := func(part []byte) {
		if len(parts) > 1 {
			parts = append(parts, ',')
		}
		parts = append(parts, part...)
	}
	flush := func() {
		if text.Len() == 0 {
			return
		}
		appendPart(claudeGeminiPart{text: text.String(), thought: thought}.json())
		text.Reset()
	}
	for event := range translatorcommon.ClaudeEventData(rawJSON) {
		root := gjson.ParseBytes(event)
		part := st.observe(root.Get("type").String(), root)
		if len(part.call) > 0 {
			flush()
			appendPart(part.call)
		} else if part.text != "" {
			if part.thought != thought {
				flush()
			}
			thought = part.thought
			text.WriteString(part.text)
		}
	}
	flush()
	return st.response(modelName, append(parts, ']'), true)
}

func GeminiTokenCount(ctx context.Context, count int64) []byte {
	return translatorcommon.GeminiTokenCountJSON(count)
}
