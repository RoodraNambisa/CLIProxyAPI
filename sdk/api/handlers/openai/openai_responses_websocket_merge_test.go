package openai

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func TestResponsesWebsocketMergeMatchesLocalHistory(t *testing.T) {
	previous := []byte(`{"model":"fixture","instructions":"keep","input":[
		{"id":"same","role":"user","content":"first <&>"},
		{"id":"same","type":"function_call","call_id":"a","arguments":"{}"},
		{"type":"custom_tool_call","call_id":"b","input":"first"},
		{"type":"message","id":"exact","nested":[9007199254740993,1.0000000000000000001]},
		true, null, "literal", [1,2]
	]}`)
	output := []byte(`[
		{"type":"message","id":"same","content":"later"},
		{"type":"function_call","id":"other","call_id":" a "},
		{"type":"custom_tool_call","id":"different","call_id":"b"},
		{"type":"function_call","id":"same","call_id":"c","arguments":"{}"}
	]`)
	next := []byte(`{"type":"response.append","previous_response_id":"resp","input":[
		{"id":"same","type":"function_call_output","call_id":"a","output":"one"},
		{"id":"same","type":"function_call_output","call_id":"a","output":"duplicate"},
		{"id":"same","type":"custom_tool_call_output","call_id":"b","output":"two"},
		{"id":"same","type":"function_call_output","call_id":"c","output":"three"},
		{"id":"same","type":"reasoning","summary":[]}
	],"opaque":9007199254740993}`)

	want, _ := legacyWebsocketMerge(t, next, previous, output)
	got, history, failure := normalizeResponseSubsequentRequest(next, previous, output, false)
	if failure != nil {
		t.Fatal(failure.Error)
	}
	for _, src := range [][]byte{previous, output, next} {
		clear(src)
	}
	// The old marshaler normalized whitespace and HTML escaping on every pass.
	compact, err := json.Marshal(json.RawMessage(got))
	if err != nil || !bytes.Equal(compact, want) || !bytes.Equal(got, history) {
		t.Fatalf("merged request or detached history differs from the local reference: %v\ngot %s\nwant %s", err, compact, want)
	}
	got[0] = '!'
	if history[0] != '{' {
		t.Fatal("mutating the outgoing request changed replay history")
	}
}

func TestResponsesWebsocketMergeVideoHistory(t *testing.T) {
	const user = `{"role":"user","content":[{"type":"input_video_reference","video_id":"clip"}]}`
	previous := []byte(`{"model":"fixture","input":[` + user + `]}`)
	for _, kind := range []string{"video_metadata_call", "video_read_call"} {
		call := `{"type":"` + kind + `","execution":"client","call_id":"v1","video_id":"clip"}`
		output := []byte("[" + call + "]")
		result := `{"type":"` + kind + `_output","execution":"client","call_id":"v1","output":"unavailable"}`
		full := "[" + user + "," + call + "," + result + "]"
		for _, input := range []string{full, "[" + result + "]"} {
			next := []byte(`{"type":"response.create","tools":[{"type":"video_read","execution":"client"}],"input":` + input + "}")
			got, saved, failure := normalizeResponseSubsequentRequest(next, previous, output, false)
			if failure != nil || gjson.GetBytes(got, "input").Raw != full || !bytes.Equal(got, saved) {
				t.Fatalf("%s: expected one reference, call and result, got %s (%v)", kind, got, failure)
			}
		}
	}
}

func TestResponsesWebsocketMergeRetainsRunsAcrossDuplicateBoundaries(t *testing.T) {
	const repeated = `{"id":"old","role":"user"}`
	previous := []byte(`{"model":"fixture","input":[` + repeated + `]}`)
	output := []byte(`[ ` + repeated + `, ` + repeated + ` ]`)
	values := strings.Repeat(`null, true, 9007199254740993, "escaped\"quote", [1,2], `, 4096) + `{"role":"user"}`
	input := `[ ` + repeated + ", " + values + ", " + repeated + ", " + repeated + `, {"id":"last"}, ` + repeated + ` ]`
	next := []byte(`{"input":` + input + `,"type":"response.append"}`)
	got, _, failure := normalizeResponseSubsequentRequest(next, previous, output, false)
	if failure != nil {
		t.Fatal(failure.Error)
	}
	want := `[` + repeated + `,` + values + `,{"id":"last"}]`
	if !json.Valid(got) || gjson.GetBytes(got, "input").Raw != want {
		t.Fatal("duplicate boundaries lost or joined unrelated array items")
	}
}

func TestResponsesWebsocketMergeRejectsInvalidArraysWithoutLosingHistory(t *testing.T) {
	for _, tc := range []struct{ name, previous, output, input string }{
		{"invalid_history", `[1,]`, `[]`, `[]`},
		{"non_array_history", `{}`, `[]`, `[]`},
		{"invalid_output", `[1]`, `[2,]`, `[]`},
		{"invalid_append", `[1]`, `[2]`, `[3,]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previous := []byte(`{"model":"fixture","input":` + tc.previous + `}`)
			original := bytes.Clone(previous)
			next := []byte(`{"type":"response.append","input":` + tc.input + `}`)
			got, history, failure := normalizeResponseSubsequentRequest(next, previous, []byte(tc.output), false)
			if got != nil || failure == nil || failure.StatusCode != http.StatusBadRequest || !bytes.Equal(original, history) || !bytes.Equal(original, previous) {
				t.Fatal("invalid merge did not return 400 with untouched previous history")
			}
			var syntax *json.SyntaxError
			var badType *json.UnmarshalTypeError
			if !errors.As(failure.Error, &syntax) && !errors.As(failure.Error, &badType) {
				t.Fatalf("lost decoder error: %v", failure.Error)
			}
		})
	}
}

func TestResponsesWebsocketMergePostRepairOnlyDeduplicatesItemIDs(t *testing.T) {
	payload := []byte(`{"input":[{"type":"function_call","id":"one","call_id":"a"},{"type":"function_call","id":"two","call_id":"a"}]}`)
	if got := dedupeResponsesWebsocketInputItemsByID(payload); &got[0] != &payload[0] {
		t.Fatal("post-repair deduplication rewrote unique items sharing a call ID")
	}
}

// Keep the former two array merges and two deduplication passes as a local
// baseline for valid, non-incremental follow-ups with array output.
func legacyWebsocketMerge(tb testing.TB, next, previous, output []byte) ([]byte, []byte) {
	decode := func(raw string) []json.RawMessage {
		var items []json.RawMessage
		if err := json.Unmarshal([]byte(raw), &items); err != nil {
			tb.Fatal(err)
		}
		return items
	}
	encode := func(items []json.RawMessage) string {
		raw, err := json.Marshal(items)
		if err != nil {
			tb.Fatal(err)
		}
		return string(raw)
	}
	input := gjson.GetBytes(next, "input")
	old := dropConsumedWebsocketCompactionTriggers(gjson.GetBytes(previous, "input"), gjson.ParseBytes(output))
	merged := encode(append(decode(old), decode(string(output))...))
	merged = encode(append(decode(merged), decode(input.Raw)...))

	items := decode(merged)
	calls := make(map[string]struct{}, len(items))
	kept := make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		if isResponsesToolCallType(gjson.GetBytes(item, "type").String()) {
			if call := strings.TrimSpace(gjson.GetBytes(item, "call_id").String()); call != "" {
				if _, seen := calls[call]; seen {
					continue
				}
				calls[call] = struct{}{}
			}
		}
		kept = append(kept, item)
	}
	items = decode(encode(kept))
	ids := make(map[[3]string]struct{}, len(items))
	kept = make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		if id := strings.TrimSpace(gjson.GetBytes(item, "id").String()); id != "" {
			kind := strings.TrimSpace(gjson.GetBytes(item, "type").String())
			if kind == "" && strings.TrimSpace(gjson.GetBytes(item, "role").String()) != "" {
				kind = "message"
			}
			key := [3]string{kind, id}
			if isResponsesToolCallType(kind) || isResponsesToolCallOutputType(kind) {
				key[2] = strings.TrimSpace(gjson.GetBytes(item, "call_id").String())
			}
			if _, seen := ids[key]; seen {
				continue
			}
			ids[key] = struct{}{}
		}
		kept = append(kept, item)
	}
	envelope := normalizeResponseTranscriptReplacement(next, previous)
	result, err := sjson.SetRawBytes(envelope, "input", []byte(encode(kept)))
	if err != nil {
		tb.Fatal(err)
	}
	return result, bytes.Clone(result)
}

func BenchmarkResponsesWebsocketMergeComparison(b *testing.B) {
	for _, tc := range []struct {
		name                     string
		sizeMiB, messages, pairs int
	}{
		{"single_1MiB", 1, 1, 1},
		{"history_1MiB_128_tools", 1, 512, 128},
		{"single_10MiB", 10, 1, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			previous := websocketMergeBenchmarkHistory(tc.messages, (tc.sizeMiB<<20)/tc.messages)
			calls := make([]string, tc.pairs)
			results := make([]string, tc.pairs)
			for i := range calls {
				calls[i] = fmt.Sprintf(`{"type":"function_call","id":"fc-%d","call_id":"call-%d","name":"lookup","arguments":"{}"}`, i, i)
				results[i] = fmt.Sprintf(`{"type":"function_call_output","id":"out-%d","call_id":"call-%d","output":"done"}`, i, i)
			}
			output := []byte("[" + strings.Join(calls, ",") + "]")
			next := []byte(`{"type":"response.append","input":[` + strings.Join(results, ",") + `]}`)
			size := int64(len(previous) + len(output) + len(next))
			b.Run("legacy", func(b *testing.B) {
				b.SetBytes(size)
				b.ReportAllocs()
				for b.Loop() {
					legacyWebsocketMerge(b, next, previous, output)
				}
			})
			b.Run("current", func(b *testing.B) {
				b.SetBytes(size)
				b.ReportAllocs()
				for b.Loop() {
					if _, _, failure := normalizeResponseSubsequentRequest(next, previous, output, false); failure != nil {
						b.Fatal(failure.Error)
					}
				}
			})
		})
	}
}
