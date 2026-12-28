package responses

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type claudeToResponsesState struct {
	stream        bool
	Searches      map[int]*claudeSearch
	Seq           int
	ResponseID    string
	CreatedAt     int64
	TextBlocks    map[int]*claudeResponsesTextBlock
	Completed     bool
	ItemDone      map[int]bool
	OutputIndexes claudeResponsesOutputIndexes
	incomplete    []byte
	FuncArgsBuf   map[int]*strings.Builder // index -> args
	// function call bookkeeping for output aggregation
	FuncNames       map[int]string // index -> function name
	FuncCallIDs     map[int]string // index -> call id
	FuncDone        map[int]bool
	ToolIdentities  map[string]claudeResponsesToolIdentity
	ReasoningBlocks map[int]*claudeResponsesTextBlock
	// usage aggregation
	Usage translatorcommon.ClaudeUsage
}

type claudeResponsesTextBlock struct {
	ID        string
	Text      strings.Builder
	Done      bool
	Signature strings.Builder
	Redacted  bool
}

var dataTag = []byte("data:")

func pickRequestJSON(originalRequestRawJSON, requestRawJSON []byte) []byte {
	if len(originalRequestRawJSON) > 0 && gjson.ValidBytes(originalRequestRawJSON) {
		return originalRequestRawJSON
	}
	if len(requestRawJSON) > 0 && gjson.ValidBytes(requestRawJSON) {
		return requestRawJSON
	}
	return nil
}

func emitEvent(event string, payload []byte) []byte {
	return translatorcommon.SSEEventData(event, payload)
}

// ConvertClaudeResponseToOpenAIResponses converts Claude SSE to OpenAI Responses SSE events.
func ConvertClaudeResponseToOpenAIResponses(ctx context.Context, modelName string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) [][]byte {
	if *param == nil {
		*param = &claudeToResponsesState{stream: true, ToolIdentities: claudeResponsesToolIdentities(originalRequestRawJSON, requestRawJSON)}
	}
	data, ok := bytes.CutPrefix(rawJSON, dataTag)
	if !ok {
		return nil
	}
	st := (*param).(*claudeToResponsesState)
	return st.consume(gjson.ParseBytes(bytes.TrimSpace(data)), modelName, originalRequestRawJSON, requestRawJSON)
}

func (st *claudeToResponsesState) resetBlocks() {
	st.Searches = nil
	st.TextBlocks = make(map[int]*claudeResponsesTextBlock)
	st.ReasoningBlocks = make(map[int]*claudeResponsesTextBlock)
	st.Completed = false
	st.ItemDone = make(map[int]bool)
	st.OutputIndexes = claudeResponsesOutputIndexes{}
	st.incomplete = nil
	st.FuncArgsBuf = make(map[int]*strings.Builder)
	st.FuncNames = make(map[int]string)
	st.FuncCallIDs = make(map[int]string)
	st.FuncDone = make(map[int]bool)
	st.Usage = translatorcommon.ClaudeUsage{}
}

// consume advances one state machine for both Responses transports. A buffered
// caller only retains output blocks; it never materializes intermediate SSE.
func (st *claudeToResponsesState) consume(root gjson.Result, modelName string, originalRequestRawJSON, requestRawJSON []byte) [][]byte {
	ev := root.Get("type").String()
	if st.TextBlocks == nil && ev != "message_start" {
		st.resetBlocks()
	}
	var out [][]byte
	if st.Completed && ev != "message_start" {
		return out
	}
	idx := int(root.Get("index").Int())
	if claudeResponsesRequiresBlockIndex(root, len(st.FuncCallIDs) > 0, st.ReasoningBlocks[0] != nil) {
		var valid bool
		idx, valid = claudeResponsesBlockIndex(root.Get("index"))
		if !valid {
			return out
		}
	}

	nextSeq := func() int { st.Seq++; return st.Seq }

	switch ev {
	case "message_start":
		st.resetBlocks()
		if msg := root.Get("message"); msg.Exists() {
			st.ResponseID = msg.Get("id").String()
			st.CreatedAt = time.Now().Unix()
			st.Usage.Merge(msg.Get("usage"))
			if st.stream {
				return st.startEvents(modelName, originalRequestRawJSON, requestRawJSON, nextSeq)
			}
		}
	case "content_block_start":
		return st.startBlock(idx, root.Get("content_block"), nextSeq)
	case "content_block_delta":
		return st.appendBlock(idx, root.Get("delta"), nextSeq)
	case "content_block_stop":
		st.closeBlock(idx)
		if st.stream && idx != st.OutputIndexes.lastBlock() {
			out = append(out, st.finalizeBlock(idx, "completed", nextSeq)...)
		}
	case "message_delta":
		st.observeStop(root.Get("delta"))
		st.Usage.Merge(root.Get("usage"))
	case "message_stop":
		if !st.stream {
			st.Completed = true
			return nil
		}
		return st.finishResponse(pickRequestJSON(originalRequestRawJSON, requestRawJSON), nextSeq)
	}

	return out
}

func (st *claudeToResponsesState) startEvents(modelName string, originalRequestRawJSON, requestRawJSON []byte, nextSeq func() int) [][]byte {
	var out [][]byte
	// response.created
	created := []byte(`{"type":"response.created","sequence_number":0,"response":{"id":"","object":"response","created_at":0,"status":"in_progress","background":false,"error":null,"output":[]}}`)
	created, _ = sjson.SetBytes(created, "sequence_number", nextSeq())
	created, _ = sjson.SetBytes(created, "response.id", st.ResponseID)
	created, _ = sjson.SetBytes(created, "response.created_at", st.CreatedAt)
	requestModel := translatorcommon.RequestModelName(originalRequestRawJSON, requestRawJSON)
	if requestModel == "" {
		requestModel = modelName
	}
	if requestModel != "" {
		created, _ = sjson.SetBytes(created, "response.model", requestModel)
	}
	out = append(out, emitEvent("response.created", created))
	// response.in_progress
	inprog := []byte(`{"type":"response.in_progress","sequence_number":0,"response":{"id":"","object":"response","created_at":0,"status":"in_progress","output":[]}}`)
	inprog, _ = sjson.SetBytes(inprog, "sequence_number", nextSeq())
	inprog, _ = sjson.SetBytes(inprog, "response.id", st.ResponseID)
	inprog, _ = sjson.SetBytes(inprog, "response.created_at", st.CreatedAt)
	if requestModel != "" {
		inprog, _ = sjson.SetBytes(inprog, "response.model", requestModel)
	}
	out = append(out, emitEvent("response.in_progress", inprog))
	return out
}

func (st *claudeToResponsesState) startBlock(idx int, cb gjson.Result, nextSeq func() int) [][]byte {
	if !cb.Exists() || st.TextBlocks[idx] != nil || st.FuncCallIDs[idx] != "" || st.ReasoningBlocks[idx] != nil {
		return nil
	}
	var out [][]byte
	switch cb.Get("type").String() {
	case "server_tool_use", "web_search_tool_result":
		return st.searchBlock(idx, cb, nextSeq)
	case "text":
		out = append(out, st.noteOutputIndex(idx, nextSeq)...)
		// open message item + content part
		block := &claudeResponsesTextBlock{ID: fmt.Sprintf("msg_%s_%d", st.ResponseID, idx)}
		st.TextBlocks[idx] = block
		block.Text.WriteString(cb.Get("text").Str)
		if !st.stream {
			return nil
		}
		item := []byte(`{"type":"response.output_item.added","sequence_number":0,"output_index":0,"item":{"id":"","type":"message","status":"in_progress","content":[],"role":"assistant"}}`)
		item, _ = sjson.SetBytes(item, "sequence_number", nextSeq())
		item, _ = sjson.SetBytes(item, "output_index", st.OutputIndexes.ByBlock[idx])
		item, _ = sjson.SetBytes(item, "item.id", block.ID)
		out = append(out, emitEvent("response.output_item.added", item))

		part := []byte(`{"type":"response.content_part.added","sequence_number":0,"item_id":"","output_index":0,"content_index":0,"part":{"type":"output_text","annotations":[],"logprobs":[],"text":""}}`)
		part, _ = sjson.SetBytes(part, "sequence_number", nextSeq())
		part, _ = sjson.SetBytes(part, "output_index", st.OutputIndexes.ByBlock[idx])
		part, _ = sjson.SetBytes(part, "item_id", block.ID)
		out = append(out, emitEvent("response.content_part.added", part))
		if block.Text.Len() > 0 {
			out = append(out, claudeResponsesTextDelta(block, st.OutputIndexes.ByBlock[idx], block.Text.String(), nextSeq()))
		}
	case "tool_use":
		callID := cb.Get("id").String()
		if callID == "" {
			break
		}
		out = append(out, st.noteOutputIndex(idx, nextSeq)...)
		name := cb.Get("name").String()
		st.FuncCallIDs[idx] = callID
		st.FuncNames[idx] = name
		if !st.stream {
			return nil
		}
		item := []byte(`{"type":"response.output_item.added","sequence_number":0,"output_index":0}`)
		item, _ = sjson.SetBytes(item, "sequence_number", nextSeq())
		item, _ = sjson.SetBytes(item, "output_index", st.OutputIndexes.ByBlock[idx])
		item, _ = sjson.SetRawBytes(item, "item", buildClaudeResponsesToolItem(st.ToolIdentities, name, callID, "", "in_progress"))
		out = append(out, emitEvent("response.output_item.added", item))
	case "thinking", "redacted_thinking":
		out = append(out, st.noteOutputIndex(idx, nextSeq)...)
		// start reasoning item
		block := newClaudeResponsesReasoningBlock(fmt.Sprintf("rs_%s_%d", st.ResponseID, idx), cb)
		st.ReasoningBlocks[idx] = block
		if !st.stream {
			return nil
		}
		item := []byte(`{"type":"response.output_item.added","sequence_number":0,"output_index":0,"item":{"id":"","type":"reasoning","status":"in_progress","summary":[]}}`)
		item, _ = sjson.SetBytes(item, "sequence_number", nextSeq())
		item, _ = sjson.SetBytes(item, "output_index", st.OutputIndexes.ByBlock[idx])
		item, _ = sjson.SetBytes(item, "item.id", block.ID)
		item, _ = sjson.SetBytes(item, "item.encrypted_content", block.Signature.String())
		out = append(out, emitEvent("response.output_item.added", item))
		if block.Redacted {
			break
		}
		// add a summary part placeholder
		part := []byte(`{"type":"response.reasoning_summary_part.added","sequence_number":0,"item_id":"","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`)
		part, _ = sjson.SetBytes(part, "sequence_number", nextSeq())
		part, _ = sjson.SetBytes(part, "item_id", block.ID)
		part, _ = sjson.SetBytes(part, "output_index", st.OutputIndexes.ByBlock[idx])
		out = append(out, emitEvent("response.reasoning_summary_part.added", part))
		if block.Text.Len() > 0 {
			out = append(out, claudeResponsesReasoningDelta(block, st.OutputIndexes.ByBlock[idx], block.Text.String(), nextSeq()))
		}
	}
	return out
}

func claudeResponsesTextDelta(block *claudeResponsesTextBlock, index int, text string, seq int) []byte {
	msg := []byte(`{"type":"response.output_text.delta","sequence_number":0,"item_id":"","output_index":0,"content_index":0,"delta":"","logprobs":[]}`)
	msg, _ = sjson.SetBytes(msg, "sequence_number", seq)
	msg, _ = sjson.SetBytes(msg, "output_index", index)
	msg, _ = sjson.SetBytes(msg, "item_id", block.ID)
	msg, _ = sjson.SetBytes(msg, "delta", text)
	return emitEvent("response.output_text.delta", msg)
}

func (st *claudeToResponsesState) appendBlock(idx int, d gjson.Result, nextSeq func() int) [][]byte {
	var out [][]byte
	switch d.Get("type").String() {
	case "text_delta":
		if st.FuncCallIDs[idx] != "" || st.ReasoningBlocks[idx] != nil {
			break
		}
		block := st.TextBlocks[idx]
		if block == nil {
			out = append(out, st.noteOutputIndex(idx, nextSeq)...)
			block = &claudeResponsesTextBlock{ID: fmt.Sprintf("msg_%s_%d", st.ResponseID, idx)}
			st.TextBlocks[idx] = block
		}
		if block.Done {
			break
		}
		if t := d.Get("text"); t.Exists() {
			block.Text.WriteString(t.String())
			if !st.stream {
				return nil
			}
			out = append(out, claudeResponsesTextDelta(block, st.OutputIndexes.ByBlock[idx], t.String(), nextSeq()))
		}
	case "input_json_delta":
		if search := st.Searches[idx]; search != nil {
			search.input.WriteString(d.Get("partial_json").Str)
			break
		}
		if _, exists := st.FuncCallIDs[idx]; !exists || st.FuncDone[idx] {
			break
		}
		if pj := d.Get("partial_json"); pj.Exists() {
			if st.FuncArgsBuf[idx] == nil {
				st.FuncArgsBuf[idx] = &strings.Builder{}
			}
			st.FuncArgsBuf[idx].WriteString(pj.String())
			if !st.stream || st.ToolIdentities[st.FuncNames[idx]].custom {
				break
			}
			msg := []byte(`{"type":"response.function_call_arguments.delta","sequence_number":0,"item_id":"","output_index":0,"delta":""}`)
			msg, _ = sjson.SetBytes(msg, "sequence_number", nextSeq())
			msg, _ = sjson.SetBytes(msg, "item_id", fmt.Sprintf("fc_%s", st.FuncCallIDs[idx]))
			msg, _ = sjson.SetBytes(msg, "output_index", st.OutputIndexes.ByBlock[idx])
			msg, _ = sjson.SetBytes(msg, "delta", pj.String())
			out = append(out, emitEvent("response.function_call_arguments.delta", msg))
		}
	case "thinking_delta":
		if block := st.ReasoningBlocks[idx]; block != nil && !block.Done && !block.Redacted {
			if t := d.Get("thinking"); t.Type == gjson.String {
				block.Text.WriteString(t.String())
				if !st.stream {
					return nil
				}
				out = append(out, claudeResponsesReasoningDelta(block, st.OutputIndexes.ByBlock[idx], t.String(), nextSeq()))
			}
		}
	case "signature_delta":
		if block := st.ReasoningBlocks[idx]; block != nil && !block.Done && !block.Redacted {
			if signature := d.Get("signature"); signature.Type == gjson.String {
				block.Signature.WriteString(signature.String())
			}
		}
	}
	return out
}

func (st *claudeToResponsesState) finishResponse(reqBytes []byte, nextSeq func() int) [][]byte {
	var out [][]byte
	eventType, responseStatus, incompleteDetails := st.terminalState()
	for _, index := range st.pendingBlockIndexes() {
		status := "completed"
		if index == st.OutputIndexes.lastBlock() {
			status = responseStatus
		}
		out = append(out, st.finalizeBlock(index, status, nextSeq)...)
	}
	st.Completed = true

	completed := []byte(`{"type":"response.completed","sequence_number":0,"response":{"id":"","object":"response","created_at":0,"status":"completed","background":false,"error":null}}`)
	completed, _ = sjson.SetBytes(completed, "type", eventType)
	completed, _ = sjson.SetBytes(completed, "response.status", responseStatus)
	if len(incompleteDetails) > 0 {
		completed, _ = sjson.SetRawBytes(completed, "response.incomplete_details", incompleteDetails)
	}
	completed, _ = sjson.SetBytes(completed, "sequence_number", nextSeq())
	completed, _ = sjson.SetBytes(completed, "response.id", st.ResponseID)
	completed, _ = sjson.SetBytes(completed, "response.created_at", st.CreatedAt)
	completed = echoResponseRequest(completed, reqBytes, true)
	output, reasoningBytes := st.orderedOutput(responseStatus)
	completed, _ = sjson.SetRawBytes(completed, "response.output", output)
	if st.Usage.HasUsage || reasoningBytes/4 > 0 {
		completed, _ = sjson.SetRawBytes(completed, "response.usage", claudeResponsesUsage(st.Usage, reasoningBytes))
	}
	return append(out, emitEvent(eventType, completed))
}

// The same request fields are echoed inside streaming events and at the top level of JSON responses.
func echoResponseRequest(out, reqBytes []byte, streaming bool) []byte {
	// Select constant paths without allocating a prefixed key per field.
	path := func(topLevel, event string) string {
		if streaming {
			return event
		}
		return topLevel
	}
	if len(reqBytes) > 0 {
		req := gjson.ParseBytes(reqBytes)
		if v := req.Get("instructions"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("instructions", "response.instructions"), v.String())
		}
		if v := req.Get("max_output_tokens"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("max_output_tokens", "response.max_output_tokens"), v.Int())
		}
		if v := req.Get("max_tool_calls"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("max_tool_calls", "response.max_tool_calls"), v.Int())
		}
		if v := req.Get("model"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("model", "response.model"), v.String())
		}
		if v := req.Get("parallel_tool_calls"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("parallel_tool_calls", "response.parallel_tool_calls"), v.Bool())
		}
		if v := req.Get("previous_response_id"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("previous_response_id", "response.previous_response_id"), v.String())
		}
		if v := req.Get("prompt_cache_key"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("prompt_cache_key", "response.prompt_cache_key"), v.String())
		}
		if v := req.Get("reasoning"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("reasoning", "response.reasoning"), v.Value())
		}
		if v := req.Get("safety_identifier"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("safety_identifier", "response.safety_identifier"), v.String())
		}
		if v := req.Get("service_tier"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("service_tier", "response.service_tier"), v.String())
		}
		if v := req.Get("store"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("store", "response.store"), v.Bool())
		}
		if v := req.Get("temperature"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("temperature", "response.temperature"), v.Float())
		}
		if v := req.Get("text"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("text", "response.text"), v.Value())
		}
		if v := req.Get("tool_choice"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("tool_choice", "response.tool_choice"), v.Value())
		}
		if v := req.Get("tools"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("tools", "response.tools"), v.Value())
		}
		if v := req.Get("top_logprobs"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("top_logprobs", "response.top_logprobs"), v.Int())
		}
		if v := req.Get("top_p"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("top_p", "response.top_p"), v.Float())
		}
		if v := req.Get("truncation"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("truncation", "response.truncation"), v.String())
		}
		if v := req.Get("user"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("user", "response.user"), v.Value())
		}
		if v := req.Get("metadata"); v.Exists() {
			out, _ = sjson.SetBytes(out, path("metadata", "response.metadata"), v.Value())
		}
	}
	return out
}

func (st *claudeToResponsesState) pendingBlockIndexes() []int {
	var indexes []int
	for _, index := range st.OutputIndexes.Blocks {
		if !st.ItemDone[index] {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

func claudeResponsesTextItem(block *claudeResponsesTextBlock) []byte {
	item := []byte(`{"id":"","type":"message","status":"completed","content":[{"type":"output_text","annotations":[],"logprobs":[],"text":""}],"role":"assistant"}`)
	item, _ = sjson.SetBytes(item, "id", block.ID)
	item, _ = sjson.SetBytes(item, "content.0.text", block.Text.String())
	return item
}

func claudeResponsesReasoningItem(block *claudeResponsesTextBlock) []byte {
	item := []byte(`{"id":"","type":"reasoning","status":"completed","summary":[{"type":"summary_text","text":""}]}`)
	item, _ = sjson.SetBytes(item, "id", block.ID)
	item, _ = sjson.SetBytes(item, "summary.0.text", block.Text.String())
	item, _ = sjson.SetBytes(item, "encrypted_content", block.Signature.String())
	if block.Redacted {
		item, _ = sjson.SetRawBytes(item, "summary", []byte("[]"))
	}
	return item
}

func claudeResponsesReasoningDelta(block *claudeResponsesTextBlock, index int, text string, sequence int) []byte {
	event := []byte(`{"type":"response.reasoning_summary_text.delta","sequence_number":0,"item_id":"","output_index":0,"summary_index":0,"delta":""}`)
	event, _ = sjson.SetBytes(event, "sequence_number", sequence)
	event, _ = sjson.SetBytes(event, "item_id", block.ID)
	event, _ = sjson.SetBytes(event, "output_index", index)
	event, _ = sjson.SetBytes(event, "delta", text)
	return emitEvent("response.reasoning_summary_text.delta", event)
}

func (st *claudeToResponsesState) orderedOutput(status string) ([]byte, int) {
	out := []byte{'['}
	reasoningBytes := 0
	last := st.OutputIndexes.lastBlock()
	for _, index := range st.OutputIndexes.Blocks {
		if len(out) > 1 {
			out = append(out, ',')
		}
		if block := st.ReasoningBlocks[index]; block != nil {
			reasoningBytes += block.Text.Len()
		}
		itemStatus := "completed"
		if index == last {
			itemStatus = status
		}
		out = append(out, st.outputItem(index, itemStatus)...)
	}
	return append(out, ']'), reasoningBytes
}

// ConvertClaudeResponseToOpenAIResponsesNonStream aggregates Claude SSE into a single OpenAI Responses JSON.
func ConvertClaudeResponseToOpenAIResponsesNonStream(ctx context.Context, model string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, _ *any) []byte {
	st := claudeToResponsesState{ToolIdentities: claudeResponsesToolIdentities(originalRequestRawJSON, requestRawJSON)}
	for data := range translatorcommon.ClaudeEventData(rawJSON) {
		st.consume(gjson.ParseBytes(data), model, originalRequestRawJSON, requestRawJSON)
	}
	// Base OpenAI Responses (non-stream) object
	out := []byte(`{"id":"","object":"response","created_at":0,"status":"completed","background":false,"error":null,"incomplete_details":null,"output":[],"usage":{"input_tokens":0,"input_tokens_details":{"cached_tokens":0},"output_tokens":0,"output_tokens_details":{},"total_tokens":0}}`)
	_, responseStatus, incompleteDetails := st.terminalState()
	out, _ = sjson.SetBytes(out, "id", st.ResponseID)
	out, _ = sjson.SetBytes(out, "created_at", st.CreatedAt)
	out, _ = sjson.SetBytes(out, "status", responseStatus)
	if len(incompleteDetails) > 0 {
		out, _ = sjson.SetRawBytes(out, "incomplete_details", incompleteDetails)
	}

	out = echoResponseRequest(out, pickRequestJSON(originalRequestRawJSON, requestRawJSON), false)
	output, reasoningBytes := st.orderedOutput(responseStatus)
	out, _ = sjson.SetRawBytes(out, "output", output)
	out, _ = sjson.SetRawBytes(out, "usage", claudeResponsesUsage(st.Usage, reasoningBytes))
	return out
}
