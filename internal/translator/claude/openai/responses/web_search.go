package responses

import (
	"bytes"
	"context"
	"regexp"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var invalidServerToolID = regexp.MustCompile(`[^A-Za-z0-9_]`)

func claudeSearchHistory(item gjson.Result) [][]byte {
	id := strings.TrimPrefix(strings.TrimPrefix(item.Get("id").Str, "ws_"), "srvtoolu_")
	if id == "" {
		return nil
	}
	id = "srvtoolu_" + invalidServerToolID.ReplaceAllString(id, "_")
	use, _ := sjson.SetBytes([]byte(`{"type":"server_tool_use","name":"web_search","input":{}}`), "id", id)
	use, _ = sjson.SetBytes(use, "input.query", item.Get("action.query").Str)
	result, _ := sjson.SetBytes([]byte(`{"type":"web_search_tool_result","content":[]}`), "tool_use_id", id)
	if content := item.Get("results"); content.IsArray() || content.IsObject() {
		result, _ = sjson.SetRawBytes(result, "content", []byte(content.Raw))
	}
	return [][]byte{use, result}
}

type claudeSearch struct {
	id, query, results string
	input              strings.Builder
}

func (s *claudeSearch) item(status string) []byte {
	query := s.query
	if s.input.Len() > 0 {
		query = gjson.Get(s.input.String(), "query").Str
	}
	out, _ := sjson.SetBytes([]byte(`{"type":"web_search_call","action":{"type":"search"}}`), "id", "ws_"+s.id)
	out, _ = sjson.SetBytes(out, "action.query", query)
	if s.results != "" {
		out, _ = sjson.SetRawBytes(out, "results", []byte(s.results))
	} else if status == "completed" {
		status = "incomplete"
	}
	out, _ = sjson.SetBytes(out, "status", status)
	return out
}

func (st *claudeToResponsesState) searchEvent(index int, status string, seq int) []byte {
	kind := "response.output_item.added"
	if status != "in_progress" {
		kind = "response.output_item.done"
		st.ItemDone[index] = true
	}
	event, _ := sjson.SetBytes([]byte("{}"), "type", kind)
	event, _ = sjson.SetBytes(event, "sequence_number", seq)
	event, _ = sjson.SetBytes(event, "output_index", st.OutputIndexes.ByBlock[index])
	event, _ = sjson.SetRawBytes(event, "item", st.Searches[index].item(status))
	return emitEvent(kind, event)
}

func (st *claudeToResponsesState) searchBlock(index int, cb gjson.Result, seq func() int) [][]byte {
	if cb.Get("type").Str == "server_tool_use" {
		id := cb.Get("id").Str
		if cb.Get("name").Str != "web_search" || id == "" || st.Searches[index] != nil {
			return nil
		}
		if st.Searches == nil {
			st.Searches = make(map[int]*claudeSearch)
		}
		out := st.noteOutputIndex(index, seq)
		st.Searches[index] = &claudeSearch{id: id, query: cb.Get("input.query").Str}
		return append(out, st.searchEvent(index, "in_progress", seq()))
	}
	for i, search := range st.Searches {
		if search.id == cb.Get("tool_use_id").Str && !st.ItemDone[i] {
			if content := cb.Get("content"); content.IsArray() || content.IsObject() {
				search.results = content.Raw
			}
			return [][]byte{st.searchEvent(i, "completed", seq())}
		}
	}
	return nil
}

// The Claude executor requests SSE even for non-streaming Responses. Reuse
// the streaming block pairing when the upstream returns server tools.
func aggregateClaudeSearch(ctx context.Context, model string, original, request, raw []byte) []byte {
	var state any
	for line := range bytes.SplitSeq(raw, []byte{'\n'}) {
		for _, event := range ConvertClaudeResponseToOpenAIResponses(ctx, model, original, request, line, &state) {
			if _, data, ok := bytes.Cut(event, []byte("\ndata: ")); ok {
				if kind := gjson.GetBytes(data, "type").Str; kind == "response.completed" || kind == "response.incomplete" {
					return []byte(gjson.GetBytes(data, "response").Raw)
				}
			}
		}
	}
	return nil
}
