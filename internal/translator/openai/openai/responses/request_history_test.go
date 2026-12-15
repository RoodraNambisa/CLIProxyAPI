package responses

import (
	"bytes"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesRequestHistoryAssembly(t *testing.T) {
	parts := strings.Repeat(`{"type":"input_text","text":"chunk"},`, 128)
	items := strings.Repeat(`{"role":"user","content":"message"},`, 256)
	body := []byte(`{"instructions":"system","input":[` + items +
		`{"role":"user","content":[` + parts + `{"type":"input_image","image_url":"fixture","detail":"high"}]},` +
		`{"type":"configuration_update","reasoning":{"effort":" HIGH "}},` +
		`{"role":"assistant","content":"check"},{"type":"function_call","name":"check","call_id":"call_1","arguments":"{}","reasoning_content":"plan"},` +
		`{"role":"user","content":"after"},{"type":"function_call_output","call_id":"call_1","output":"ok"}],` +
		`"reasoning":{"effort":"low"}}`)
	before := bytes.Clone(body)
	got := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("fixture", body, true)
	if !bytes.Equal(body, before) || !gjson.ValidBytes(got) {
		t.Fatal("history conversion corrupted the input or output")
	}
	clear(body)
	root := gjson.ParseBytes(got)
	messages := root.Get("messages")
	if messages.Get("#").Int() != 261 || messages.Get("0.content").Str != "system" ||
		messages.Get("256.content").Str != "message" || messages.Get("257.content.#").Int() != 129 ||
		messages.Get("257.content.127.text").Str != "chunk" || messages.Get("257.content.128.image_url.detail").Str != "high" ||
		messages.Get("258.tool_calls.0.id").Str != "call_1" || messages.Get("258.content").Str != "check" ||
		messages.Get("259.tool_call_id").Str != "call_1" || messages.Get("260.content").Str != "after" {
		t.Fatalf("message count=%d parts=%d last items=%s %s %s %s", messages.Get("#").Int(), messages.Get("257.content.#").Int(),
			messages.Get("258").Raw, messages.Get("259").Raw, messages.Get("260").Raw, messages.Get("261").Raw)
	}
	if root.Get("reasoning_effort").Str != "high" {
		t.Fatal("registered Chat conversion ignored the latest update")
	}
}
