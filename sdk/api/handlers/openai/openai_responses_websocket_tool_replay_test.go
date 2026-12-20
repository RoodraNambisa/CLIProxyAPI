package openai

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestWebsocketReplayNamedToolResults(t *testing.T) {
	const named = `{"type":"function_call_output","name":"automation_update","output":"heartbeat"}`
	const emptyID = `{"type":"function_call_output","name":"delegate","call_id":" ","output":"ok"}`
	for _, ref := range []string{"", `"previous_response_id":"prev",`} {
		payload := []byte(`{` + ref + `"input":[` + named + `,
			{"type":"function_call_output","output":"missing"},
			{"type":"function_call_output","name":"  ","output":"blank"},
			{"type":"function_call_output","name":42,"output":"number"},
			{"type":"custom_tool_call_output","name":"x","output":"custom"},
			{"type":"function_call","name":"x","arguments":"{}"},` + emptyID + `]}`)
		turn := newResponsesWebsocketToolCacheTurn(newWebsocketToolPairState())
		got := turn.repairRequest(t.Context(), payload)
		if gjson.GetBytes(got, "input").Raw != "["+named+","+emptyID+"]" {
			t.Fatalf("unexpected standalone results: %s", got)
		}
		if len(turn.pending.outputs)+len(turn.pending.calls) != 0 {
			t.Fatal("standalone results must not populate the pair cache")
		}
	}
	// A named output with an ID is subject to the normal orphan check.
	orphan := []byte(`{"input":[{"type":"function_call_output","name":"tool","call_id":"unknown","output":"bad"}]}`)
	if got := repairResponsesWebsocketToolCalls(newWebsocketToolPairState(), orphan); gjson.GetBytes(got, "input.#").Int() != 0 {
		t.Fatalf("orphaned result survived repair: %s", got)
	}
}

func TestWebsocketReplayToolCacheOrigins(t *testing.T) {
	const (
		meta   = `"internal_chat_message_metadata_passthrough"`
		call   = `{"type":"function_call","name":"read","call_id":"a","arguments":"{}",` + meta + `:{"turn":"t","content_token_count":8}}`
		custom = `{"type":"custom_tool_call","name":"patch","call_id":"b","input":"x","\u0069nternal_chat_message_metadata_passthrough":{"content\u005ftoken_count":2}}`
		result = `{"type":"function_call_output","call_id":"a","output":"ok",` + meta + `:{"content_token_count":19}}`
	)
	for _, direct := range []bool{false, true} {
		state := newWebsocketToolPairState()
		turn := newResponsesWebsocketToolCacheTurn(state)
		for _, event := range []string{
			`{"type":"response.output_item.done","item":` + custom + `}`,
			`{"type":"response.completed","response":{"id":"last","output":[` + call + `]}}`,
		} {
			payload := []byte(event)
			if direct {
				recordResponsesWebsocketToolCallsFromPayload(state, payload)
			} else {
				turn.recordResponse(payload)
			}
			if string(payload) != event {
				t.Fatal("changed the downstream event")
			}
			clear(payload)
		}
		if !direct {
			if len(state.calls) != 0 || turn.responseID != "last" {
				t.Fatal("transaction published calls early or retained the source buffer")
			}
			turn.succeeded = true
			turn.commit()
		}
		next := []byte(`{"input":[` + result + `,{"type":"custom_tool_call_output","call_id":"b","output":"done"}]}`)
		replay := newResponsesWebsocketToolCacheTurn(state)
		got := replay.repairRequest(t.Context(), next)
		items := gjson.GetBytes(got, "input").Array()
		if len(items) != 4 || items[0].Get("internal_chat_message_metadata_passthrough").Raw != `{"turn":"t"}` ||
			items[1].Raw != result || items[2].Get("internal_chat_message_metadata_passthrough").Exists() || items[2].Get("input").Str != "x" {
			t.Fatalf("incorrect cached replay (direct=%t): %s", direct, got)
		}
		clear(next)
		clear(got)
		replay.succeeded = true
		replay.commit()
		client := []byte(`{"input":[` + call + `]}`)
		repaired := repairResponsesWebsocketToolCalls(state, client)
		if gjson.GetBytes(repaired, "input").Raw != "["+call+","+result+"]" {
			t.Fatalf("client metadata lost on cache round trip: %s", repaired)
		}
	}
}

func TestWebsocketReplayRepairPreservesRawInput(t *testing.T) {
	const pair = `{"type":"function_call","call_id":"one","name":"read","arguments":"{}"},  {"type":"function_call_output","call_id":"one","output":"<&>"}`
	raw := []byte(`{ "input" : [ ` + pair + ` ], "n": 9007199254740993 }`)
	state := newWebsocketToolPairState()
	turn := newResponsesWebsocketToolCacheTurn(state)
	got := turn.repairRequest(t.Context(), raw)
	if &got[0] != &raw[0] {
		t.Fatal("repair reserialized an unchanged request")
	}
	clear(raw)
	turn.succeeded = true
	turn.commit()
	next := []byte(`{ "input" : [ {"type":"function_call","call_id":"one","name":"read","arguments":"{}"}, {"type":"function_call","call_id":"drop"} ], "n": 9007199254740993 }`)
	before := bytes.Clone(next)
	got = newResponsesWebsocketToolCacheTurn(state).repairRequest(t.Context(), next)
	if !bytes.Equal(next, before) || !json.Valid(got) || string(got) != `{ "input" : [`+strings.Replace(pair, ",  ", ",", 1)+`], "n": 9007199254740993 }` {
		t.Fatalf("cache or original values corrupted: %s", got)
	}
}

func TestWebsocketReplayRepairSelectsEffectiveInput(t *testing.T) {
	const pair = `[{"type":"function_call","call_id":"a"},{"type":"function_call_output","call_id":"a","output":"ok"}]`
	for _, raw := range []string{
		`{"input":` + pair + `} trailing`,
		`{"input":{},"input":` + pair + `}`,
		`{"input":` + pair + `,"input":[]}`,
	} {
		turn := newResponsesWebsocketToolCacheTurn(newWebsocketToolPairState())
		if got := turn.repairRequest(t.Context(), []byte(raw)); string(got) != raw || len(turn.pending.calls)+len(turn.pending.outputs) != 0 {
			t.Fatalf("changed or cached an invalid or shadowed array: %s", got)
		}
	}
	const prefix = `  {"previous_response_id":"stale","input":[1],"previous_response_id":null,"INPUT":`
	raw := []byte(prefix + `[{"type":"function\u005fcall_output","call_id":"missing"}]}`)
	if got := repairResponsesWebsocketToolCalls(newWebsocketToolPairState(), raw); string(got) != prefix+"[]}" {
		t.Fatalf("repaired the wrong array or used a shadowed reference: %s", got)
	}
}

func TestWebsocketReplayPartialAnswerReinsertsOnlyMatchedCall(t *testing.T) {
	const (
		call   = `{"type":"function_call","call_id":"a","name":"read","arguments":"{}","internal_chat_message_metadata_passthrough":{"content_token_count":3}}`
		output = `[` + call + `,{"type":"custom_tool_call","call_id":"b","name":"patch","input":"x"}]`
	)
	state := newWebsocketToolPairState()
	previous := newResponsesWebsocketToolCacheTurn(state)
	previous.recordResponse([]byte(`{"type":"response.done","response":{"id":"last","output":` + output + `}}`))
	previous.succeeded = true
	previous.commit()
	raw := []byte(`{"type":"response.create","input":[{"type":"function_call_output","call_id":"a","output":"keep"},{"role":"user","content":"summary"}]}`)
	old := []byte(`{"model":"test","input":[{"role":"user","content":"stale"}]}`)
	normalized, _, errMsg := normalizeResponsesWebsocketRequestWithContext(raw, old, []byte(output), "last", false)
	if errMsg != nil {
		t.Fatal(errMsg.Error)
	}
	repaired := newResponsesWebsocketToolCacheTurn(state).repairRequest(t.Context(), normalized)
	items := gjson.GetBytes(repaired, "input").Array()
	if len(items) != 3 || items[0].Get("call_id").Str != "a" || items[1].Get("output").Str != "keep" ||
		items[2].Get("content").Str != "summary" || bytes.Contains(repaired, []byte("content_token_count")) {
		t.Fatalf("partial answer replayed stale history or lost the valid result: %s", repaired)
	}
}

func BenchmarkWebsocketReplayToolRepair(b *testing.B) {
	large := strings.Repeat("x", 1<<20)
	const call = `{"type":"function_call","name":"read","call_id":"a","arguments":"{}"}`
	const output = `{"type":"function_call_output","call_id":"a","output":"ok"}`
	message := `{"type":"message","content":"` + large + `"}`
	for _, tc := range []struct{ name, items string }{
		{"unchanged", message + "," + call + "," + output},
		{"insert", message + "," + output},
		{"large_result", call + `,{"type":"function_call_output","call_id":"a","output":"` + large + `"}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			raw := []byte(`{"input":[` + tc.items + `]}`)
			state := newWebsocketToolPairState()
			state.recordCall("a", []byte(call))
			b.ReportAllocs()
			for b.Loop() {
				turn := newResponsesWebsocketToolCacheTurn(state)
				turn.repairRequest(b.Context(), raw)
				turn.succeeded = true
				turn.commit()
			}
		})
	}
	b.Run("response", func(b *testing.B) {
		raw := []byte(`{"type":"response.completed","response":{"id":"last","output":[` + message + "," + call + `]}}`)
		turn := newResponsesWebsocketToolCacheTurn(newWebsocketToolPairState())
		b.ReportAllocs()
		for b.Loop() {
			turn.recordResponse(raw)
		}
	})
}
