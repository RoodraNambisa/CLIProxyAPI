package responses

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	geminicommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	geministream "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/stream"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type geminiToResponsesState struct {
	usage      geministream.Usage
	vertex     *vertexCalls
	images     *nanoImageStream
	Seq        int
	ResponseID string
	CreatedAt  int64
	Started    bool
	Completed  bool

	// message aggregation
	MsgOpened    bool
	MsgClosed    bool
	MsgIndex     int
	CurrentMsgID string
	TextBuf      strings.Builder

	// reasoning aggregation
	ReasoningOpened bool
	ReasoningIndex  int
	ReasoningItemID string
	ReasoningEnc    string
	ReasoningBuf    strings.Builder
	ReasoningClosed bool

	// function call aggregation (keyed by output_index)
	NextIndex       int
	FuncArgsBuf     map[int]*strings.Builder
	FuncNames       map[int]string
	FuncCallIDs     map[int]string
	FuncDone        map[int]bool
	callMetadata    map[int]string
	afterServerTool bool
	ToolIdentities  map[string]geminiResponsesToolIdentity
}

// responseIDCounter provides a process-wide unique counter for synthesized response identifiers.
var responseIDCounter uint64

// funcCallIDCounter provides a process-wide unique counter for function call identifiers.
var funcCallIDCounter uint64

func pickRequestJSON(originalRequestRawJSON, requestRawJSON []byte) []byte {
	if len(originalRequestRawJSON) > 0 && gjson.ValidBytes(originalRequestRawJSON) {
		return originalRequestRawJSON
	}
	if len(requestRawJSON) > 0 && gjson.ValidBytes(requestRawJSON) {
		return requestRawJSON
	}
	return nil
}

func unwrapRequestRoot(root gjson.Result) gjson.Result {
	req := root.Get("request")
	if !req.Exists() {
		return root
	}
	if req.Get("model").Exists() || req.Get("input").Exists() || req.Get("instructions").Exists() {
		return req
	}
	return root
}

func unwrapGeminiResponseRoot(root gjson.Result) gjson.Result {
	resp := root.Get("response")
	if !resp.Exists() {
		return root
	}
	// Vertex-style Gemini responses wrap the actual payload in a "response" object.
	if resp.Get("candidates").Exists() || resp.Get("responseId").Exists() || resp.Get("usageMetadata").Exists() {
		return resp
	}
	return root
}

func emitEvent(event string, payload []byte) []byte {
	return translatorcommon.SSEEventData(event, payload)
}

// ConvertGeminiResponseToOpenAIResponses converts Gemini SSE chunks into OpenAI Responses SSE events.
func ConvertGeminiResponseToOpenAIResponses(ctx context.Context, modelName string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) [][]byte {
	if *param == nil {
		*param = &geminiToResponsesState{}
	}
	st := (*param).(*geminiToResponsesState)
	st.initTools(originalRequestRawJSON, requestRawJSON)

	rawJSON = bytes.TrimSpace(bytes.TrimPrefix(rawJSON, []byte("data:")))
	if len(rawJSON) == 0 || st.Completed {
		return [][]byte{}
	}
	endOfStream := bytes.Equal(rawJSON, []byte("[DONE]"))
	if endOfStream {
		if !st.Started {
			return [][]byte{}
		}
		rawJSON = []byte(`{"candidates":[{"finishReason":"STOP"}]}`)
	}

	root := gjson.ParseBytes(rawJSON)
	if !root.Exists() {
		return [][]byte{}
	}
	root = unwrapGeminiResponseRoot(root)
	usageFrame := rawJSON
	if len(root.Raw) != len(rawJSON) {
		usageFrame = []byte(root.Raw)
	}
	usageOnFrame := st.usage.Observe(usageFrame)

	var out [][]byte
	if !st.Started {
		out = st.start(root)
	}
	finish := root.Get("candidates.0.finishReason").String() != ""
	if st.images != nil || geminicommon.IsNanoBanana3(modelName) || geminicommon.IsNanoBanana3(root.Get("modelVersion").String()) {
		if st.images == nil {
			st.images = newNanoImageStream(requestRawJSON, originalRequestRawJSON)
		}
		out = append(out, st.images.collect(root, st, st.nextSequence)...)
		finish = endOfStream || len(st.images.finished) >= st.images.expected
	}

	out = st.appendParts(out, root.Get("candidates.0.content.parts"))

	// Validate pending arguments at the candidate boundary, even when
	// delivery of the completed response must wait for usage.
	if st.vertex != nil {
		if finish && len(st.vertex.active) != 0 && st.vertex.err == nil {
			st.vertex.err = fmt.Errorf("incomplete Vertex function call")
		}
		if st.vertex.err != nil {
			st.Completed = true
			return nil
		}
	}

	if !endOfStream && st.waitForUsage(ctx) {
		finish = usageOnFrame
	}
	if finish {
		out = st.finalizeReasoning(out)
		out = st.finalizeMessage(out)
		out = st.finishOpenCalls(out)
		out = append(out, st.completedEvent(originalRequestRawJSON, requestRawJSON))
		st.Completed = true
	}
	return out
}

// Executors provide a trusted [DONE] at clean EOF. Without that guarantee
// a standalone finish frame can be the only terminal signal.
func (st *geminiToResponsesState) waitForUsage(ctx context.Context) bool {
	if st.usage.FinishReason == "" || st.AwaitingImageCandidates() {
		return false
	}
	if ctx != nil {
		if alt, ok := ctx.Value("alt").(string); ok && (alt == "" || alt == "sse") {
			return true
		}
	}
	return st.usage.Metadata.Exists()
}

func (st *geminiToResponsesState) nextSequence() int {
	st.Seq++
	return st.Seq
}

func (st *geminiToResponsesState) responsePayload(data []byte) []byte {
	data, _ = sjson.SetBytes(data, "sequence_number", st.nextSequence())
	data, _ = sjson.SetBytes(data, "response.id", st.ResponseID)
	data, _ = sjson.SetBytes(data, "response.created_at", st.CreatedAt)
	return data
}

func (st *geminiToResponsesState) partPayload(data []byte, itemID string, index int) []byte {
	data, _ = sjson.SetBytes(data, "sequence_number", st.nextSequence())
	data, _ = sjson.SetBytes(data, "item_id", itemID)
	data, _ = sjson.SetBytes(data, "output_index", index)
	return data
}

func geminiResponseID(root gjson.Result) string {
	id := root.Get("responseId").String()
	if id == "" {
		return fmt.Sprintf("resp_%x_%d", time.Now().UnixNano(), atomic.AddUint64(&responseIDCounter, 1))
	}
	if !strings.HasPrefix(id, "resp_") {
		return "resp_" + id
	}
	return id
}

func (st *geminiToResponsesState) start(root gjson.Result) [][]byte {
	st.ResponseID = geminiResponseID(root)
	if v := root.Get("createTime"); v.Exists() {
		if t, errParseCreateTime := time.Parse(time.RFC3339Nano, v.String()); errParseCreateTime == nil {
			st.CreatedAt = t.Unix()
		}
	}
	if st.CreatedAt == 0 {
		st.CreatedAt = time.Now().Unix()
	}

	created := []byte(`{"type":"response.created","sequence_number":0,"response":{"id":"","object":"response","created_at":0,"status":"in_progress","background":false,"error":null,"output":[]}}`)
	inprog := []byte(`{"type":"response.in_progress","sequence_number":0,"response":{"id":"","object":"response","created_at":0,"status":"in_progress"}}`)

	st.Started = true
	st.NextIndex = 0
	return [][]byte{
		emitEvent("response.created", st.responsePayload(created)),
		emitEvent("response.in_progress", st.responsePayload(inprog)),
	}
}

func (st *geminiToResponsesState) appendParts(out [][]byte, parts gjson.Result) [][]byte {
	if !parts.IsArray() {
		return out
	}
	parts.ForEach(func(_, part gjson.Result) bool {
		if st.images != nil && (part.Get("inlineData").Exists() || part.Get("inline_data").Exists()) {
			return true
		}
		if st.ignoreServerTool(part) {
			return true
		}
		if part.Get("thought").Bool() {
			out = st.appendReasoning(out, part)
			return true
		}
		if text := part.Get("text").String(); text != "" {
			out = st.appendText(out, text)
			return true
		}
		if fc := functionPart(part); fc.IsObject() {
			out = st.appendCall(out, fc, geminicommon.PartSignature(part))
			return st.VertexStreamError() == nil
		}
		return true
	})
	return out
}

func (st *geminiToResponsesState) appendReasoning(out [][]byte, part gjson.Result) [][]byte {
	if st.ReasoningClosed {
		return out
	}
	if value := geminicommon.PartSignature(part); value != "" {
		st.ReasoningEnc = strings.Clone(value)
	}
	if !st.ReasoningOpened {
		st.ReasoningOpened = true
		st.ReasoningIndex = st.NextIndex
		st.NextIndex++
		st.ReasoningItemID = fmt.Sprintf("rs_%s_%d", st.ResponseID, st.ReasoningIndex)
		item := []byte(`{"type":"response.output_item.added","sequence_number":0,"output_index":0,"item":{"id":"","type":"reasoning","status":"in_progress","encrypted_content":"","summary":[]}}`)
		item, _ = sjson.SetBytes(item, "sequence_number", st.nextSequence())
		item, _ = sjson.SetBytes(item, "output_index", st.ReasoningIndex)
		item, _ = sjson.SetBytes(item, "item.id", st.ReasoningItemID)
		item, _ = sjson.SetBytes(item, "item.encrypted_content", st.ReasoningEnc)
		out = append(out, emitEvent("response.output_item.added", item))
		partAdded := []byte(`{"type":"response.reasoning_summary_part.added","sequence_number":0,"item_id":"","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`)
		partAdded = st.partPayload(partAdded, st.ReasoningItemID, st.ReasoningIndex)
		out = append(out, emitEvent("response.reasoning_summary_part.added", partAdded))
	}

	if text := part.Get("text").String(); text != "" {
		st.ReasoningBuf.WriteString(text)
		msg := []byte(`{"type":"response.reasoning_summary_text.delta","sequence_number":0,"item_id":"","output_index":0,"summary_index":0,"delta":""}`)
		msg = st.partPayload(msg, st.ReasoningItemID, st.ReasoningIndex)
		msg, _ = sjson.SetBytes(msg, "delta", text)
		out = append(out, emitEvent("response.reasoning_summary_text.delta", msg))
	}
	return out
}

func (st *geminiToResponsesState) finalizeReasoning(out [][]byte) [][]byte {
	if !st.ReasoningOpened || st.ReasoningClosed {
		return out
	}
	full := st.ReasoningBuf.String()
	textDone := []byte(`{"type":"response.reasoning_summary_text.done","sequence_number":0,"item_id":"","output_index":0,"summary_index":0,"text":""}`)
	textDone = st.partPayload(textDone, st.ReasoningItemID, st.ReasoningIndex)
	textDone, _ = sjson.SetBytes(textDone, "text", full)
	out = append(out, emitEvent("response.reasoning_summary_text.done", textDone))

	partDone := []byte(`{"type":"response.reasoning_summary_part.done","sequence_number":0,"item_id":"","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`)
	partDone = st.partPayload(partDone, st.ReasoningItemID, st.ReasoningIndex)
	partDone, _ = sjson.SetBytes(partDone, "part.text", full)
	out = append(out, emitEvent("response.reasoning_summary_part.done", partDone))

	itemDone := []byte(`{"type":"response.output_item.done","sequence_number":0,"output_index":0,"item":{"id":"","type":"reasoning","encrypted_content":"","summary":[{"type":"summary_text","text":""}]}}`)
	itemDone, _ = sjson.SetBytes(itemDone, "sequence_number", st.nextSequence())
	itemDone, _ = sjson.SetBytes(itemDone, "item.id", st.ReasoningItemID)
	itemDone, _ = sjson.SetBytes(itemDone, "output_index", st.ReasoningIndex)
	itemDone, _ = sjson.SetBytes(itemDone, "item.encrypted_content", st.ReasoningEnc)
	itemDone, _ = sjson.SetBytes(itemDone, "item.summary.0.text", full)
	out = append(out, emitEvent("response.output_item.done", itemDone))

	st.ReasoningClosed = true
	return out
}

func (st *geminiToResponsesState) appendText(out [][]byte, text string) [][]byte {
	out = st.finalizeReasoning(out)
	if !st.MsgOpened {
		st.MsgOpened = true
		st.MsgIndex = st.NextIndex
		st.NextIndex++
		st.CurrentMsgID = fmt.Sprintf("msg_%s_0", st.ResponseID)
		item := []byte(`{"type":"response.output_item.added","sequence_number":0,"output_index":0,"item":{"id":"","type":"message","status":"in_progress","content":[],"role":"assistant"}}`)
		item, _ = sjson.SetBytes(item, "sequence_number", st.nextSequence())
		item, _ = sjson.SetBytes(item, "output_index", st.MsgIndex)
		item, _ = sjson.SetBytes(item, "item.id", st.CurrentMsgID)
		out = append(out, emitEvent("response.output_item.added", item))
		partAdded := []byte(`{"type":"response.content_part.added","sequence_number":0,"item_id":"","output_index":0,"content_index":0,"part":{"type":"output_text","annotations":[],"logprobs":[],"text":""}}`)
		partAdded = st.partPayload(partAdded, st.CurrentMsgID, st.MsgIndex)
		out = append(out, emitEvent("response.content_part.added", partAdded))
	}
	// A tool closes the item once. Later deltas still contribute to the
	// same message in response.completed, without another item.added.
	st.TextBuf.WriteString(text)
	msg := []byte(`{"type":"response.output_text.delta","sequence_number":0,"item_id":"","output_index":0,"content_index":0,"delta":"","logprobs":[]}`)
	msg = st.partPayload(msg, st.CurrentMsgID, st.MsgIndex)
	msg, _ = sjson.SetBytes(msg, "delta", text)
	out = append(out, emitEvent("response.output_text.delta", msg))
	return out
}

func (st *geminiToResponsesState) finalizeMessage(out [][]byte) [][]byte {
	if !st.MsgOpened || st.MsgClosed {
		return out
	}
	fullText := st.TextBuf.String()
	done := []byte(`{"type":"response.output_text.done","sequence_number":0,"item_id":"","output_index":0,"content_index":0,"text":"","logprobs":[]}`)
	done = st.partPayload(done, st.CurrentMsgID, st.MsgIndex)
	done, _ = sjson.SetBytes(done, "text", fullText)
	out = append(out, emitEvent("response.output_text.done", done))
	partDone := []byte(`{"type":"response.content_part.done","sequence_number":0,"item_id":"","output_index":0,"content_index":0,"part":{"type":"output_text","annotations":[],"logprobs":[],"text":""}}`)
	partDone = st.partPayload(partDone, st.CurrentMsgID, st.MsgIndex)
	partDone, _ = sjson.SetBytes(partDone, "part.text", fullText)
	out = append(out, emitEvent("response.content_part.done", partDone))
	final := []byte(`{"type":"response.output_item.done","sequence_number":0,"output_index":0,"item":{"id":"","type":"message","status":"completed","content":[{"type":"output_text","text":""}],"role":"assistant"}}`)
	final, _ = sjson.SetBytes(final, "sequence_number", st.nextSequence())
	final, _ = sjson.SetBytes(final, "output_index", st.MsgIndex)
	final, _ = sjson.SetBytes(final, "item.id", st.CurrentMsgID)
	final, _ = sjson.SetBytes(final, "item.content.0.text", fullText)
	out = append(out, emitEvent("response.output_item.done", final))

	st.MsgClosed = true
	return out
}

// The first frame can be the only one carrying the original request.
// Prepare the shared call buffers before either Gemini or Vertex uses them.
func (st *geminiToResponsesState) initTools(original, translated []byte) {
	if st.ToolIdentities == nil {
		st.ToolIdentities = geminiResponsesToolIdentities(original, translated)
	}
	if st.FuncArgsBuf == nil {
		st.FuncArgsBuf = make(map[int]*strings.Builder)
	}
	if st.FuncNames == nil {
		st.FuncNames = make(map[int]string)
	}
	if st.FuncCallIDs == nil {
		st.FuncCallIDs = make(map[int]string)
	}
	if st.FuncDone == nil {
		st.FuncDone = make(map[int]bool)
	}
}

func (st *geminiToResponsesState) appendCall(out [][]byte, fc gjson.Result, metadata string) [][]byte {
	// Message done events must precede the next output_item.added.
	out = st.finalizeReasoning(out)
	out = st.finalizeMessage(out)

	if translatorcommon.IsVertexStreamingFunctionCall(fc) || st.vertex != nil && len(st.vertex.active) > 0 && !fc.Get("args").Exists() {
		return append(out, st.vertexArguments(fc, metadata, st.nextSequence)...)
	}
	name := fc.Get("name").String()
	idx := st.NextIndex
	st.NextIndex++
	if st.FuncArgsBuf[idx] == nil {
		st.FuncArgsBuf[idx] = &strings.Builder{}
	}
	if st.FuncCallIDs[idx] == "" {
		st.FuncCallIDs[idx] = fmt.Sprintf("call_%d_%d", time.Now().UnixNano(), atomic.AddUint64(&funcCallIDCounter, 1))
	}
	st.FuncNames[idx] = name
	st.rememberCallMetadata(idx, metadata)

	argsJSON := "{}"
	if args := fc.Get("args"); args.Exists() {
		argsJSON = args.Raw
	}
	if st.FuncArgsBuf[idx].Len() == 0 && argsJSON != "" {
		st.FuncArgsBuf[idx].WriteString(argsJSON)
	}

	item := []byte(`{"type":"response.output_item.added","sequence_number":0,"output_index":0}`)
	item, _ = sjson.SetBytes(item, "sequence_number", st.nextSequence())
	item, _ = sjson.SetBytes(item, "output_index", idx)
	item, _ = sjson.SetRawBytes(item, "item", buildGeminiResponsesToolItem(st.ToolIdentities, name, st.FuncCallIDs[idx], "", "in_progress", ""))
	out = append(out, emitEvent("response.output_item.added", item))

	return st.appendCallArguments(out, idx, argsJSON, true)
}

// Ordinary Gemini calls carry the entire argument value in one part. A
// terminal flush only sends done events for previously buffered arguments.
func (st *geminiToResponsesState) appendCallArguments(out [][]byte, idx int, argsJSON string, sendDelta bool) [][]byte {
	name := st.FuncNames[idx]
	eventBase, field, value := geminiResponsesToolArguments(st.ToolIdentities, name, argsJSON)
	itemID := geminiResponsesToolItemID(st.ToolIdentities, name, st.FuncCallIDs[idx])

	if sendDelta && value != "" {
		kind := eventBase + ".delta"
		delta := []byte(`{"type":"","sequence_number":0,"item_id":"","output_index":0,"delta":""}`)
		delta, _ = sjson.SetBytes(delta, "type", kind)
		delta = st.partPayload(delta, itemID, idx)
		delta, _ = sjson.SetBytes(delta, "delta", value)
		out = append(out, emitEvent(kind, delta))
	}
	if st.FuncDone[idx] {
		return out
	}
	kind := eventBase + ".done"
	done := []byte(`{"type":"","sequence_number":0,"item_id":"","output_index":0}`)
	done, _ = sjson.SetBytes(done, "type", kind)
	done = st.partPayload(done, itemID, idx)
	done, _ = sjson.SetBytes(done, field, value)
	out = append(out, emitEvent(kind, done))

	itemDone := []byte(`{"type":"response.output_item.done","sequence_number":0,"output_index":0}`)
	itemDone, _ = sjson.SetBytes(itemDone, "sequence_number", st.nextSequence())
	itemDone, _ = sjson.SetBytes(itemDone, "output_index", idx)
	itemDone, _ = sjson.SetRawBytes(itemDone, "item", buildGeminiResponsesToolItem(st.ToolIdentities, name, st.FuncCallIDs[idx], argsJSON, "completed", st.callMetadata[idx]))
	out = append(out, emitEvent("response.output_item.done", itemDone))

	st.FuncDone[idx] = true
	return out
}

func (st *geminiToResponsesState) callArguments(idx int) string {
	if b := st.FuncArgsBuf[idx]; b != nil && b.Len() > 0 {
		return b.String()
	}
	return "{}"
}

func (st *geminiToResponsesState) finishOpenCalls(out [][]byte) [][]byte {
	var pending []int
	for idx := range st.FuncArgsBuf {
		if !st.FuncDone[idx] {
			pending = append(pending, idx)
		}
	}
	if len(pending) == 0 {
		return out
	}
	slices.Sort(pending)
	for _, idx := range pending {
		out = st.appendCallArguments(out, idx, st.callArguments(idx), false)
	}
	return out
}
