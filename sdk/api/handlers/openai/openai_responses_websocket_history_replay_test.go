package openai

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestWebsocketHistoryReplayPendingTools(t *testing.T) {
	const (
		old     = `{"role":"user","content":"old prompt"}`
		call    = `{"type":"function_call","name":"read","call_id":"a","arguments":"{}"}`
		custom  = `{"type":"custom_tool_call","name":"patch","call_id":"b","input":"","status":"completed"}`
		result  = `{"type":"function_call_output","call_id":" a ","output":"ok"}`
		patched = `{"type":"custom_tool_call_output","call_id":"b","output":"done"}`
		summary = `{"role":"user","content":"compact summary"}`
		replay  = `{"type":"message","role":"assistant","content":"continuation"}`
		pair    = call + "," + custom
	)
	previous := []byte(`{"model":"test","instructions":"keep","input":[` + old + `]}`)
	for _, tc := range []struct {
		name, kind, reference, output, input string
		replace                              bool
	}{
		{"unanswered function", "response.create", "", call, summary, true},
		{"unanswered custom", "response.create", "", custom, summary, true},
		{"partial answers", "response.create", "", pair, result + "," + summary, true},
		{"unrelated output", "response.create", "", custom, result, true},
		{"wrong item type", "response.create", "", call, `{"type":"message","call_id":"a"}`, true},
		{"both answered", "response.create", "", pair, patched + "," + result, false},
		{"answered in response", "response.create", "", call + "," + result, summary, false},
		{"placeholder", "response.create", "", `{"type":"function_call","call_id":"a","name":"read"}`, summary, false},
		{"unfinished", "response.create", "", `{"type":"custom_tool_call","name":"patch","call_id":"b","input":"","status":"in_progress"}`, summary, false},
		{"explicit append", "response.append", "", pair, result + "," + summary, false},
		{"append assistant", "response.append", "", call, result + "," + replay, false},
		{"append tool pair", "response.append", "", call, result + "," + custom + "," + patched, false},
		{"referenced create", "response.create", "last", pair, result + "," + summary, false},
		{"referenced append", "response.append", "last", pair, result + "," + replay, false},
	} {
		for _, incremental := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/incremental=%t", tc.name, incremental), func(t *testing.T) {
				ref := ""
				if tc.reference != "" {
					ref = `,"previous_response_id":"` + tc.reference + `"`
				}
				raw := []byte(`{"type":"` + tc.kind + `"` + ref + `,"input":[` + tc.input + `]}`)
				output := []byte("[" + tc.output + "]")
				got, snapshot, errMsg := normalizeResponsesWebsocketRequestWithContext(raw, previous, output, "last", incremental)
				if errMsg != nil {
					t.Fatal(errMsg.Error)
				}
				delta := incremental && tc.reference != ""
				want := tc.input
				if !tc.replace && !delta {
					want = old + "," + tc.output + "," + want
				}
				root := gjson.ParseBytes(got)
				if root.Get("input").Raw != "["+want+"]" || root.Get("previous_response_id").Exists() != delta {
					t.Fatalf("wrong history selection, want items %s, incremental=%t, got %s", want, delta, got)
				}
				if root.Get("model").Str != "test" || root.Get("instructions").Str != "keep" || !root.Get("stream").Bool() || root.Get("type").Exists() {
					t.Fatalf("incorrect envelope: %s", got)
				}
				if !bytes.Equal(got, snapshot) || &got[0] == &snapshot[0] {
					t.Fatal("history must be an independent copy of the outgoing request")
				}
			})
		}
	}
}

func TestWebsocketHistoryReplayOnlyCleansUpstreamItems(t *testing.T) {
	const (
		metadata = `"internal_chat_message_metadata_passthrough"`
		count    = `"content_token_count"`
		old      = `{"role":"user",` + metadata + `:{` + count + `:101}}`
		result   = `{"type":"function_call_output","call_id":"a","output":"ok",` + metadata + `:{` + count + `:102}}`
	)
	arguments := strings.Repeat("a", 64<<10)
	previous := []byte(`{"model":"test","input":[` + old + `]}`)
	next := []byte(`{"type":"response.create","previous_response_id":"last","input":[` + result + `]}`)
	output := []byte(`[
		{"type":"message","id":"first",` + metadata + `:{"turn":"t",` + count + `:1,"time":9007199254740993}},
		{"type":"message","id":"duplicate",` + metadata + `:{` + count + `:2},"tag":"one","tag":"two"},
		{"type":"message","id":"duplicate","content":"discard"},
		{"type":"message","\u0069nternal_chat_message_metadata_passthrough":{"content\u005ftoken_count":3,"keep":true,` + count + `:4},` + metadata + `:{` + count + `:5}},
		{"type":"message",` + metadata + `:null,` + count + `:6,"nested":{` + metadata + `:{` + count + `:7}}},
		{"type":"function_call","call_id":"a","name":"test","arguments":"` + arguments + `",` + metadata + `:{` + count + `:8}}
	]`)
	before := bytes.Clone(output)
	got, history, errMsg := normalizeResponsesWebsocketRequestWithContext(next, previous, output, "last", false)
	if errMsg != nil {
		t.Fatal(errMsg.Error)
	}
	if !json.Valid(got) || !bytes.Equal(got, history) || !bytes.Equal(output, before) || gjson.GetBytes(got, "previous_response_id").Exists() {
		t.Fatal("full replay corrupted the request, history or source response")
	}
	items := gjson.GetBytes(got, "input").Array()
	if len(items) != 7 || items[0].Raw != old || items[6].Raw != result {
		t.Fatal("client history, result or deduplication changed")
	}
	if got := items[1].Get("internal_chat_message_metadata_passthrough").Raw; got != `{"turn":"t","time":9007199254740993}` {
		t.Fatalf("wrong replay metadata: %s", got)
	}
	if items[2].Raw != `{"type":"message","id":"duplicate","tag":"one","tag":"two"}` {
		t.Fatalf("emptied passthrough or duplicate siblings: %s", items[2].Raw)
	}
	if items[3].Raw != `{"type":"message","\u0069nternal_chat_message_metadata_passthrough":{"keep":true}}` {
		t.Fatalf("escaped and duplicate metadata keys: %s", items[3].Raw)
	}
	if items[4].Raw != gjson.ParseBytes(output).Get("4").Raw {
		t.Fatal("changed a null, nested or unrelated field")
	}
	if items[5].Get("internal_chat_message_metadata_passthrough").Exists() || items[5].Get("arguments").Str != arguments {
		t.Fatal("replayed function call did not keep its arguments and drop its output-only metadata")
	}
}

func TestWebsocketHistoryReplaySanitizerBoundaries(t *testing.T) {
	const metadata = `"internal_chat_message_metadata_passthrough":{"content_token_count":42}`
	for _, raw := range []string{
		`{` + metadata + `,"unknown":}`,
		`{` + metadata + `} trailing`,
		`[{` + metadata + `}]`,
		`{ "internal_chat_message_metadata_passthrough":{}, "content_token_count": 42 }`,
		`{"type":"message","internal_chat_message_metadata_passthrough":[{"content_token_count":1}]}`,
	} {
		if got := responsesWebsocketReplaySanitizedItem(raw); got != raw {
			t.Fatalf("unexpected rewrite %q -> %q", raw, got)
		}
	}
	if got := responsesWebsocketReplaySanitizedItem("{" + metadata + "}"); got != "{}" {
		t.Fatalf("removing the only field should preserve the item, got %q", got)
	}
}
