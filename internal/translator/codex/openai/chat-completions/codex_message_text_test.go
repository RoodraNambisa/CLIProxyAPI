package chat_completions

import (
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestCodexChatMessageRecovery(t *testing.T) {
	const a = `{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"a","phase":"final_answer"}}`
	const b = `{"type":"response.output_item.added","output_index":1,"item":{"type":"message","id":"b"}}`
	const da = `{"type":"response.output_text.delta","item_id":"a","delta":"A","sequence_number":3}`
	const db = `{"type":"response.output_text.delta","output_index":1,"delta":"B"}`
	const fa = `{"type":"response.output_item.done","output_index":0,"item":{"type":"message","content":[{"type":"output_text","text":"A中"},{"type":"output_text","text":"文"}]}}`
	const fb = `{"type":"response.output_item.done","item":{"type":"message","id":"b","content":[{"type":"output_text","text":"B!"}]}}`
	const comment = `{"type":"response.output_item.done","item":{"id":"c","type":"message","phase":"commentary","content":[{"type":"output_text","text":"check"}]}}`
	const done = `{"type":"response.completed","response":{"status":"completed","usage":{"total_tokens":9}}}`
	const final = `{"type":"response.done","response":{"id":"resp","status":"completed","output":[{"type":"message","id":"c","phase":"commentary","content":[{"type":"output_text","text":"check"}]},{"type":"message","id":"b","phase":"final_answer","content":[{"type":"output_text","text":"B!"}]}],"usage":{"total_tokens":9}}}`
	for _, tc := range []struct {
		name               string
		events             []string
		content, reasoning string
	}{
		{"overlap and duplicate", []string{a, b, da, db, da, fb, fa, fa, done, done}, "A中文\n\nB!", ""},
		{"late phase", []string{`{"type":"response.output_text.delta","item_id":"c","delta":"ch"}`, comment, comment, final}, "B!", "check"},
		{"phase on done after added", []string{
			`{"type":"response.output_item.added","output_index":0,"item":{"id":"c","type":"message","content":[]}}`,
			`{"type":"response.output_text.delta","item_id":"c","delta":"ch"}`,
			`{"type":"response.output_text.done","item_id":"c","text":"check"}`,
			comment, final,
		}, "B!", "check"},
		{"phase on terminal", []string{
			`{"type":"response.output_item.added","output_index":0,"item":{"id":"c","type":"message"}}`,
			`{"type":"response.output_text.delta","item_id":"c","delta":"ch"}`, final,
		}, "B!", "check"},
		{"completion only", []string{final}, "B!", "check"},
		{"mixed keys", []string{a, `{"type":"response.output_text.delta","delta":"A"}`, fa, b, db, fb, done}, "A中文\n\nB!", ""},
		{"part fallback", []string{a, da, `{"type":"response.output_text.done","item_id":"a","text":"A中"}`, fa, done}, "A中文", ""},
		{"unknown item", []string{`{"type":"response.output_text.delta","item_id":"x","delta":"kept"}`, done}, "kept", ""},
		{"empty delta", []string{`{"type":"response.output_text.delta","item_id":"c","delta":""}`, comment, done}, "", "check"},
		{"reasoning", []string{`{"type":"response.reasoning_text.delta","delta":"r"}`, comment, `{"type":"response.reasoning_text.delta","delta":"s"}`, done}, "", "r\n\ncheck\n\ns"},
		{"reuse", []string{a, da, `{"type":"response.created","response":{"id":"new"}}`, fa, done}, "AA中文", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var state any
			var content, reasoning strings.Builder
			ends, usage := 0, 0
			for _, event := range tc.events {
				for _, chunk := range ConvertCodexResponseToOpenAI(t.Context(), "fixture", nil, nil, []byte("data: "+event), &state) {
					if ends > 0 {
						t.Fatal("late data")
					}
					content.WriteString(gjson.GetBytes(chunk, "choices.0.delta.content").Str)
					reasoning.WriteString(gjson.GetBytes(chunk, "choices.0.delta.reasoning_content").Str)
					if gjson.GetBytes(chunk, "choices.0.finish_reason").Str != "" {
						ends++
					}
					if gjson.GetBytes(chunk, "usage.total_tokens").Int() == 9 {
						usage++
					}
				}
			}
			if content.String() != tc.content || reasoning.String() != tc.reasoning || ends != 1 || usage != 1 {
				t.Fatalf("content=%q reasoning=%q ends=%d usage=%d", content.String(), reasoning.String(), ends, usage)
			}
		})
	}
}

func TestCodexChatMessageNonStreamPhases(t *testing.T) {
	raw := []byte(`{"type":"response.completed","response":{"status":"completed","output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"r"}]},{"type":"message","phase":"commentary","content":[{"type":"output_text","text":"check"}]},{"type":"message","phase":"final_answer","content":[{"type":"output_text","text":"A"}]},{"type":"message","content":[]},{"type":"message","content":[{"type":"output_text","text":"B"}]}]}}`)
	msg := gjson.GetBytes(ConvertCodexResponseToOpenAINonStream(t.Context(), "", nil, nil, raw, nil), "choices.0.message")
	if msg.Get("content").Str != "A\n\nB" || msg.Get("reasoning_content").Str != "r\n\ncheck" {
		t.Fatal(msg.Raw)
	}
}
