package common

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Keep the alias in request-local state. A user function named tool_search is
// never reclassified without a winning client declaration.
type searchBridgeState struct {
	inner any
	name  string
	items map[string]bool
}

func searchBridgeName(original []byte) string {
	if !bytes.Contains(original, []byte("tool_search")) && !bytes.Contains(original, []byte(`\u`)) {
		return ""
	}
	search := inspectToolSearch(gjson.Parse(unsafe.String(unsafe.SliceData(original), len(original))))
	if !search.declaration.Exists() {
		return ""
	}
	return search.name
}

// WithResponsesToolSearch wraps only the protocols that use the function
// bridge. Native Responses and all existing translators keep their own state.
func WithResponsesToolSearch(base interfaces.TranslateResponse) interfaces.TranslateResponse {
	out := base
	out.NonStream = func(ctx context.Context, model string, original, request, raw []byte, param *any) []byte {
		data := base.NonStream(ctx, model, original, request, raw, param)
		if name := searchBridgeName(original); name != "" {
			return restoreSearchOutput(data, "output", name)
		}
		return data
	}
	out.Stream = func(ctx context.Context, model string, original, request, raw []byte, param *any) [][]byte {
		if *param == nil {
			if name := searchBridgeName(original); name != "" {
				*param = &searchBridgeState{name: name, items: make(map[string]bool)}
			}
		}
		state, ok := (*param).(*searchBridgeState)
		if !ok {
			return base.Stream(ctx, model, original, request, raw, param)
		}
		chunks := base.Stream(ctx, model, original, request, raw, &state.inner)
		kept := chunks[:0]
		for _, chunk := range chunks {
			if event := state.restore(chunk); len(event) > 0 {
				kept = append(kept, event)
			}
		}
		return kept
	}
	return out
}

func restoreSearchItem(item gjson.Result, name string) []byte {
	if item.Get("type").Str != "function_call" || item.Get("name").Str != name || item.Get("namespace").Str != "" {
		return nil
	}
	id, status := item.Get("call_id").Str, item.Get("status").Str
	call := []byte(`{"id":"","type":"tool_search_call","execution":"client","status":"","call_id":"","arguments":{}}`)
	call, _ = sjson.SetBytes(call, "id", "tsc_"+id)
	call, _ = sjson.SetBytes(call, "call_id", id)
	if arguments, ok := ResponsesToolArgumentsObject(item.Get("arguments")); ok {
		call, _ = sjson.SetRawBytes(call, "arguments", []byte(arguments))
	} else if status == "completed" {
		status = "incomplete"
	}
	call, _ = sjson.SetBytes(call, "status", status)
	return call
}

func restoreSearchOutput(data []byte, path, name string) []byte {
	for i, item := range gjson.GetBytes(data, path).Array() {
		if call := restoreSearchItem(item, name); call != nil {
			data, _ = sjson.SetRawBytes(data, path+"."+strconv.Itoa(i), call)
		}
	}
	return data
}

func (s *searchBridgeState) restore(chunk []byte) []byte {
	_, data, found := bytes.Cut(chunk, []byte("\ndata: "))
	if !found {
		return chunk
	}
	root := gjson.ParseBytes(data)
	kind := root.Get("type").Str
	switch kind {
	case "response.output_item.added", "response.output_item.done":
		item := root.Get("item")
		call := restoreSearchItem(item, s.name)
		if call == nil {
			return chunk
		}
		s.items[strings.Clone(item.Get("id").Str)] = true
		data, _ = sjson.SetRawBytes(data, "item", call)
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		if s.items[root.Get("item_id").Str] {
			return nil
		}
		return chunk
	case "response.completed", "response.incomplete":
		data = restoreSearchOutput(data, "response.output", s.name)
	default:
		return chunk
	}
	return SSEEventData(kind, data)
}
