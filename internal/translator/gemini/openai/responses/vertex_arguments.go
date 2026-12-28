package responses

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type vertexCalls struct {
	active     []*common.VertexStreamingToolCall
	inputBytes int
	err        error
}

func (st *geminiToResponsesState) VertexStreamError() error {
	if st.vertex == nil {
		return nil
	}
	return st.vertex.err
}

// Match explicit IDs first. Never guess between overlapping calls when an
// anonymous continuation could update more than one argument tree.
func (st *geminiToResponsesState) vertexArguments(fc gjson.Result, metadata string, next func() int) [][]byte {
	if st.vertex == nil {
		st.vertex = &vertexCalls{}
	}
	calls := st.vertex
	calls.inputBytes += len(fc.Raw)
	if calls.inputBytes > 16<<20 {
		calls.err = fmt.Errorf("Vertex argument stream too large")
		return nil
	}
	id, name := fc.Get("id").String(), fc.Get("name").String()
	match := -1
	for i, call := range calls.active {
		if !call.CanContinueWith(fc) {
			continue
		}
		if id != "" && id == call.UpstreamID {
			match = i
			break
		}
		if match != -1 {
			calls.err = fmt.Errorf("ambiguous Vertex argument continuation")
			return nil
		}
		match = i
	}
	added := match < 0
	if added {
		if name == "" || len(calls.active) >= 64 {
			calls.err = fmt.Errorf("invalid or excessive Vertex function calls")
			return nil
		}
		callID := fmt.Sprintf("call_%s_%d", st.ResponseID, atomic.AddUint64(&funcCallIDCounter, 1))
		match = len(calls.active)
		calls.active = append(calls.active, common.NewVertexStreamingToolCall(name, name, id, callID, st.NextIndex))
		st.NextIndex++
	}
	call := calls.active[match]
	st.rememberCallMetadata(call.Index, metadata)
	if call.UpstreamID == "" {
		call.UpstreamID = id
	}
	delta, done := call.Assembler.PushFunctionCall(fc)
	if err := call.Assembler.Err(); err != nil {
		calls.err = fmt.Errorf("invalid Vertex argument delta")
		return nil
	}
	var events [][]byte
	event := func(kind string) []byte {
		data, _ := sjson.SetBytes(nil, "type", kind)
		data, _ = sjson.SetBytes(data, "output_index", call.Index)
		data, _ = sjson.SetBytes(data, "sequence_number", next())
		return data
	}
	item := func(kind, status, arguments string) {
		meta := ""
		if status == "completed" {
			meta = st.callMetadata[call.Index]
		}
		data, _ := sjson.SetRawBytes(event(kind), "item", buildGeminiResponsesToolItem(st.ToolIdentities, call.Name, call.ID, arguments, status, meta))
		events = append(events, emitEvent(kind, data))
	}
	if added {
		item("response.output_item.added", "in_progress", "")
	}
	args := call.Assembler.FullArguments()
	base, field, value := geminiResponsesToolArguments(st.ToolIdentities, call.Name, args)
	emitArgs := func(kind, key, v string) {
		data, _ := sjson.SetBytes(event(kind), "item_id", geminiResponsesToolItemID(st.ToolIdentities, call.Name, call.ID))
		data, _ = sjson.SetBytes(data, key, v)
		events = append(events, emitEvent(kind, data))
	}
	if geminiResponsesToolIsCustom(st.ToolIdentities, call.Name) {
		if !done {
			return events
		}
		delta = value
	}
	if delta != "" {
		emitArgs(base+".delta", "delta", delta)
	}
	if done {
		if !gjson.Valid(args) {
			calls.err = fmt.Errorf("invalid final Vertex arguments")
			return nil
		}
		emitArgs(base+".done", field, value)
		item("response.output_item.done", "completed", args)
		st.FuncArgsBuf[call.Index] = &strings.Builder{}
		st.FuncArgsBuf[call.Index].WriteString(args)
		st.FuncNames[call.Index] = call.Name
		st.FuncCallIDs[call.Index] = call.ID
		st.FuncDone[call.Index] = true
		calls.active = slices.Delete(calls.active, match, match+1)
	}
	return events
}
