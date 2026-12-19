package helps

import (
	"bytes"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	openairesponses "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/openai/openai/responses"
	"github.com/tidwall/gjson"
)

func TestOpenAIToolResultsTextOnlyPreservesRolesPairingAndBusinessJSON(t *testing.T) {
	body := []byte(`{"custom":9007199254740993,"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,AA=="}}]},{"role":"tool","tool_call_id":"call-a","content":[{"type":"text","text":"before"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AA=="}},{"type":"input_image","image_url":"fixture"},{"type":"image","source":{"data":"fixture"}},{"image_url":"business","text":"business text","integer":9007199254740993},{"type":"text","text":"after"}]},{"role":"tool","tool_call_id":"call-b","content":"opaque [image_url]"},{"role":"tool","content":{"text":"business","integer":9007199254740993}},{"role":"tool","content":null}]}`)
	original := bytes.Clone(body)
	out := NormalizeOpenAIToolResultsTextOnly(body)
	want := "before\n\n" + openAIToolResultImageOmittedText + "\n\n" + openAIToolResultImageOmittedText + "\n\n" + openAIToolResultImageOmittedText + "\n\n" + `{"image_url":"business","text":"business text","integer":9007199254740993}` + "\n\nafter"
	if !bytes.Equal(body, original) || gjson.GetBytes(out, "messages.1.content").Str != want || gjson.GetBytes(out, "messages.1.tool_call_id").Str != "call-a" || gjson.GetBytes(out, "messages.2.content").Str != "opaque [image_url]" {
		t.Fatal("tool normalization changed the source, pairing or ordered content")
	}
	if gjson.GetBytes(out, "messages.0").Raw != gjson.GetBytes(body, "messages.0").Raw || gjson.GetBytes(out, "custom").Raw != "9007199254740993" || gjson.GetBytes(out, "messages.3.content").Str != `{"text":"business","integer":9007199254740993}` || gjson.GetBytes(out, "messages.4.content").Str != "null" {
		t.Fatal("normalization rewrote unrelated fields or interpreted business JSON as protocol content")
	}
	for _, input := range []string{`{"messages":[]}`, `{"messages":[{"role":"tool","content":"text"}]}`, `{"messages":[{"role":"tool","content":[]}] garbage`} {
		if got := NormalizeOpenAIToolResultsTextOnly([]byte(input)); string(got) != input {
			t.Fatal("normalization changed an unaffected or malformed request")
		}
	}
}

func TestOpenAIToolResultsTextOnlyRequiresExplicitSelectedModel(t *testing.T) {
	compat := &config.OpenAICompatibility{Models: []config.OpenAICompatibilityModel{
		{Name: "text-model", Alias: "pool", InputModalities: []string{" TEXT "}},
		{Name: "vision-model", Alias: "pool", InputModalities: []string{"text", "image"}},
		{Name: "text-model(high)", InputModalities: []string{"text", "audio"}},
		{Name: "kimi-k2"},
	}}
	for _, tc := range []struct {
		upstream, requested string
		want                bool
	}{
		{"text-model", "pool", true}, {"text-model(low)", "pool", true}, {"text-model(high)", "pool", false},
		{"vision-model", "pool", false}, {"unknown", "pool", false}, {"kimi-k2", "kimi-k2", false}, {"", "", false},
	} {
		if got := ShouldNormalizeOpenAIToolResultsForModel(compat, tc.upstream, tc.requested); got != tc.want {
			t.Fatalf("wrong text-only policy for %s/%s", tc.upstream, tc.requested)
		}
	}
	compat.Models[1].InputModalities = []string{"text"}
	if !ShouldNormalizeOpenAIToolResultsForModel(compat, "unknown", "pool") {
		t.Fatal("unambiguous text-only alias pool was not recognized")
	}
	compat.Disabled = true
	if ShouldNormalizeOpenAIToolResultsForModel(compat, "text-model", "pool") {
		t.Fatal("disabled compatibility configuration enabled content rewriting")
	}
}

func TestResponsesToolResultsTextOnlyPreservesCustomPairAndNonToolInput(t *testing.T) {
	body := []byte(`{"input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"fixture"}]},{"type":"custom_tool_call_output","call_id":"custom-call","output":[{"type":"output_text","text":"before"},{"type":"input_image","image_url":"fixture"}]}]}`)
	out := NormalizeResponsesToolResultsTextOnly(body)
	if gjson.GetBytes(out, "input.0").Raw != gjson.GetBytes(body, "input.0").Raw || gjson.GetBytes(out, "input.1.call_id").Str != "custom-call" || gjson.GetBytes(out, "input.1.output").Str != "before\n\n"+openAIToolResultImageOmittedText || !gjson.GetBytes(body, "input.1.output").IsArray() {
		t.Fatal("native Responses tool normalization lost identity, content ordering or original input")
	}
}

func TestOpenAIToolResultsRelayParallelAttribution(t *testing.T) {
	const calls = `{"type":"function_call","name":"see","call_id":"a","arguments":"{}"},
			{"type":"custom_tool_call","name":"read","call_id":"b","input":"x"},`
	const a = `{"type":"function_call_output","call_id":"a","output":[{"type":"input_text","text":"captured"},{"type":"input_image","image_url":"data:image/png;base64,AQ=="}]},`
	const b = `{"type":"custom_tool_call_output","call_id":"b","output":"plain"}`
	const reminder = `{"role":"user","content":"reminder"}`
	for _, history := range []string{reminder + "," + a + b, a + reminder + "," + b, a + b + "," + reminder} {
		raw := []byte(`{"model":"fixture","input":[` + calls + history + `]}`)
		chat := openairesponses.ConvertOpenAIResponsesRequestToOpenAIChatCompletions("fixture", raw, true)
		before := bytes.Clone(chat)
		vision := gjson.GetBytes(chat, "messages").Array()
		if len(vision) != 4 || vision[1].Get("content").Str != "captured" || vision[2].Get("content").Str != "plain" ||
			vision[3].Get("content.0.text").Str != "Images returned by the preceding tool call(s):" ||
			vision[3].Get("content.1.text").Str != "Tool call a:" || vision[3].Get("content.2.image_url.url").Str != "data:image/png;base64,AQ==" ||
			vision[3].Get("content.3.text").Str != "reminder" {
			t.Fatalf("bad parallel attribution: %s", chat)
		}
		out := NormalizeOpenAIToolResultsTextOnly(chat)
		msgs := gjson.GetBytes(out, "messages").Array()
		if len(msgs) != 4 || msgs[1].Get("tool_call_id").Str != "a" || msgs[1].Get("content").Str != "captured\n\n"+openAIToolResultImageOmittedText ||
			msgs[2].Get("tool_call_id").Str != "b" || msgs[2].Get("content").Str != "plain" || msgs[3].Get("content.#").Int() != 1 ||
			msgs[3].Get("content.0.text").Str != "reminder" || bytes.Contains(out, []byte("image_url")) {
			t.Fatalf("lost reminder or marked the wrong tool: %s", out)
		}
		if !bytes.Equal(chat, before) || !bytes.Equal(NormalizeOpenAIToolResultsTextOnly(out), out) {
			t.Fatal("normalizing the same request twice changed the retry or output")
		}
	}
}

func TestOpenAIToolResultsRelayMixedFiles(t *testing.T) {
	raw := []byte(`{"input":[
		{"type":"function_call","name":"see","call_id":"a","arguments":"{}"},
		{"type":"function_call","name":"read","call_id":"b","arguments":"{}"},
		{"type":"custom_tool_call","name":"fetch","call_id":"c","input":"x"},
		{"type":"function_call_output","call_id":"a","output":[{"type":"input_image","image_url":"data:image/png;base64,AQ=="},{"type":"input_file","file_data":"data:application/pdf;base64,Ag==","filename":"a.pdf"}]},
		{"type":"custom_tool_call_output","call_id":"c","output":{"type":"file","file":{"file_id":"tool-pdf"}}},
		{"type":"function_call_output","call_id":"b","output":[{"type":"input_image","image_url":"data:image/png;base64,Aw=="}]},
		{"role":"user","content":[{"type":"input_text","text":"compare"},{"type":"input_file","file_id":"user-pdf"},{"type":"input_image","image_url":"https://fixture.invalid/user"}]}
	]}`)
	chat := openairesponses.ConvertOpenAIResponsesRequestToOpenAIChatCompletions("fixture", raw, false)
	vision := gjson.GetBytes(chat, "messages").Array()
	if len(vision) != 6 || vision[1].Get("content").Str != openairesponses.ToolResultMediaPlaceholder ||
		vision[2].Get("content").Str != openairesponses.ToolResultDocumentPlaceholder || vision[3].Get("content").Str != openairesponses.ToolResultImagePlaceholder ||
		vision[4].Get("content.0.text").Str != "Media returned by the preceding tool call(s):" || vision[4].Get("content.#").Int() != 8 {
		t.Fatalf("unexpected media layout: %s", chat)
	}
	out := NormalizeOpenAIToolResultsTextOnly(chat)
	msgs := gjson.GetBytes(out, "messages").Array()
	if len(msgs) != 6 || msgs[1].Get("content").Str != openairesponses.ToolResultDocumentPlaceholder+"\n\n"+openAIToolResultImageOmittedText ||
		msgs[2].Raw != vision[2].Raw || msgs[3].Get("content").Str != openAIToolResultImageOmittedText ||
		msgs[5].Raw != vision[5].Raw || msgs[5].Get("content.1.file.file_id").Str != "user-pdf" || msgs[5].Get("content.2.image_url.url").Str != "https://fixture.invalid/user" {
		t.Fatalf("user attachments or tool attribution changed: %s", out)
	}
	parts := msgs[4].Get("content")
	if parts.Get("#").Int() != 5 || parts.Get("0.text").Str != "Documents returned by the preceding tool call(s):" ||
		parts.Get("1.text").Str != "Tool call a:" || parts.Get("2.file.filename").Str != "a.pdf" ||
		parts.Get("2.file.file_data").Str != "data:application/pdf;base64,Ag==" || parts.Get("3.text").Str != "Tool call c:" ||
		parts.Get("4.file.file_id").Str != "tool-pdf" || bytes.Contains(out, []byte("data:image/")) {
		t.Fatalf("wrong document relay: %s", out)
	}
}

func TestOpenAIToolResultsRelaySingleAndRepeatedCalls(t *testing.T) {
	raw := []byte(`{"input":[
		{"type":"function_call","name":"view","call_id":"x"},
		{"type":"function_call_output","call_id":"x","output":"[{\"type\":\"input_image\",\"image_url\":\"data:image/png;base64,AQ==\"}]"},
		{"type":"function_call","name":"view","call_id":"x"},
		{"type":"function_call_output","call_id":"x","output":[{"type":"input_text","text":"second"},{"type":"input_image","image_url":"data:image/png;base64,Ag=="}]}
	]}`)
	chat := openairesponses.ConvertOpenAIResponsesRequestToOpenAIChatCompletions("fixture", raw, false)
	out := NormalizeOpenAIToolResultsTextOnly(chat)
	msgs := gjson.GetBytes(out, "messages").Array()
	if len(msgs) != 4 || msgs[1].Get("content").Str != openAIToolResultImageOmittedText || msgs[3].Get("content").Str != "second\n\n"+openAIToolResultImageOmittedText ||
		bytes.Contains(out, []byte("image_url")) || !bytes.Equal(out, NormalizeOpenAIToolResultsTextOnly(out)) {
		t.Fatalf("synthetic relay was retained or affected a different turn: %s", out)
	}
}

func TestOpenAIToolResultsRelayPreservesUnrelatedParts(t *testing.T) {
	const tools = `{"role":"tool","tool_call_id":"a","content":"img"},{"role":"tool","tool_call_id":"b","content":"ok"}`
	const relay = `{"type":"text","text":"Images returned by the preceding tool call(s):"},{"type":"text","text":"Tool call a:"},{"type":"image_url","image_url":{"url":"https://fixture.invalid/tool"}}`
	const tail = `{"type":"text","text":"Tool call a:"},{"type":"file","file":{"file_id":"user-file"}},{"type":"image_url","image_url":{"url":"https://fixture.invalid/user"}}`
	raw := []byte(`{"messages":[` + tools + `,{"role":"user","content":[` + relay + "," + tail + `]}]}`)
	out := NormalizeOpenAIToolResultsTextOnly(raw)
	if gjson.GetBytes(out, "messages.2.content").Raw != "["+tail+"]" || gjson.GetBytes(out, "messages.1.content").Str != "ok" {
		t.Fatalf("stripped user content matching a tool label: %s", out)
	}
	for _, input := range []string{
		`{"messages":[{"role":"user","content":[` + relay + `]}]}`,
		`{"messages":[` + tools + `,{"role":"assistant","content":"done"},{"role":"user","content":[` + relay + `]}]}`,
		`{"messages":[` + tools + `,{"role":"user","content":[` + tail + `]}]}`,
		`{"messages":[` + tools + `,{"role":"user","content":[{"type":"text","text":"Images returned by the preceding tool call(s):"},{"type":"text","text":"Tool call unknown:"},{"type":"image_url","image_url":{"url":"user"}}]}]}`,
	} {
		if got := NormalizeOpenAIToolResultsTextOnly([]byte(input)); string(got) != input {
			t.Fatalf("changed unrelated message: %s", got)
		}
	}
}
