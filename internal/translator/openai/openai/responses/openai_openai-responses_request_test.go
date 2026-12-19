package responses

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesToolImageRelay(t *testing.T) {
	for _, kind := range []string{"function_call", "custom_tool_call"} {
		for _, stream := range []bool{false, true} {
			for _, encoded := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/stream=%t/encoded=%t", kind, stream, encoded), func(t *testing.T) {
					output := `[{"type":"input_text","text":"seen"},{"type":"input_image","image_url":"data:image/png;base64,AQ==","detail":"original"},{"type":"image_url","image_url":{"url":"https://fixture.invalid/2","detail":"low"}},{"type":"output_text","text":"done"}]`
					if encoded {
						output = strconv.Quote(output)
					}
					raw := []byte(fmt.Sprintf(`{"input":[
						{"type":%q,"call_id":"a","name":"view","arguments":"{}","input":"x"},
						{"type":%q,"call_id":"a","output":%s},
						{"role":"user","content":"next"}]}`, kind, kind+"_output", output))
					before := bytes.Clone(raw)
					out := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("model", raw, stream)
					if !bytes.Equal(raw, before) || !gjson.ValidBytes(out) {
						t.Fatal("invalid translation or modified request")
					}
					clear(raw)
					msgs := gjson.GetBytes(out, "messages").Array()
					if len(msgs) != 3 || msgs[0].Get("tool_calls.0.id").Str != "a" || msgs[1].Get("role").Str != "tool" ||
						msgs[1].Get("tool_call_id").Str != "a" || msgs[1].Get("content").Str != "seen\ndone" || msgs[2].Get("role").Str != "user" {
						t.Fatalf("wrong pairing or text: %s", out)
					}
					parts := msgs[2].Get("content")
					if parts.Get("#").Int() != 4 || parts.Get("0.text").Str != ToolResultImageRelayNotice ||
						parts.Get("1.image_url.url").Str != "data:image/png;base64,AQ==" || parts.Get("1.image_url.detail").Str != "high" ||
						parts.Get("2.image_url.url").Str != "https://fixture.invalid/2" || parts.Get("2.image_url.detail").Str != "low" ||
						parts.Get("3.text").Str != "next" {
						t.Fatalf("wrong merged parts: %s", out)
					}
				})
			}
		}
	}
}

func TestResponsesToolRelayOnlyMergesRealTextUsers(t *testing.T) {
	const history = `{"input":[{"type":"function_call","call_id":"x","name":"view","arguments":"{}"},
		{"type":"function_call_output","call_id":"x","output":[{"type":"text","text":"  "},{"type":"input_image","image_url":"https://fixture.invalid/tool"}]},`
	for _, tc := range []struct {
		name, item string
		merge      bool
		path, want string
	}{
		{"array", `{"role":"user","content":[{"type":"input_text","text":"one"},{"type":"input_text","text":"two"}]}`, true, "content.3.text", "two"},
		{"developer", `{"role":"developer","content":"rules"}`, false, "content", "rules"},
		{"blank", `{"role":"user","content":"  "}`, false, "content", "  "},
		{"blank array", `{"role":"user","content":[{"type":"input_text","text":"   "}]}`, false, "content.0.text", "   "},
		{"image", `{"role":"user","content":[{"type":"input_text","text":"compare"},{"type":"input_image","image_url":"https://fixture.invalid/user"}]}`, false, "content.1.image_url.url", "https://fixture.invalid/user"},
		{"file", `{"role":"user","content":[{"type":"input_text","text":"read"},{"type":"input_file","file_id":"user-pdf","filename":"user.pdf"}]}`, false, "content.1.file.file_id", "user-pdf"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("model", []byte(history+tc.item+`]}`), false)
			msgs := gjson.GetBytes(out, "messages").Array()
			count := 4
			if tc.merge {
				count = 3
			}
			if len(msgs) != count || msgs[1].Get("content").Str != ToolResultImagePlaceholder ||
				msgs[2].Get("role").Str != "user" || msgs[2].Get("content.1.image_url.url").Str != "https://fixture.invalid/tool" ||
				msgs[count-1].Get(tc.path).Str != tc.want {
				t.Fatalf("unexpected relay boundary: %s", out)
			}
		})
	}
}

func TestResponsesToolRelayHistoryAndOrphan(t *testing.T) {
	raw := []byte(`{"input":[
		{"type":"function_call","call_id":"x","name":"view","arguments":"{}"},
		{"type":"function_call_output","call_id":"x","output":{"type":"input_image","image_url":"https://fixture.invalid/1"}},
		{"role":"assistant","content":"again"},
		{"type":"function_call","call_id":"x","name":"view","arguments":"{}"},
		{"type":"function_call_output","call_id":"x","output":[{"type":"input_image","image_url":"https://fixture.invalid/2"}]},
		{"type":"custom_tool_call_output","call_id":"orphan","output":[{"type":"input_image","image_url":"https://fixture.invalid/3"},{"type":"text","text":"orphan"}]}]}`)
	out := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("model", raw, true)
	msgs := gjson.GetBytes(out, "messages").Array()
	if len(msgs) != 7 || msgs[1].Get("content").Str != ToolResultImagePlaceholder ||
		msgs[2].Get("content.1.image_url.url").Str != "https://fixture.invalid/1" ||
		msgs[3].Get("content").Str != "again" || msgs[3].Get("tool_calls.0.id").Str != "x" ||
		msgs[5].Get("content.1.image_url.url").Str != "https://fixture.invalid/2" ||
		msgs[6].Get("role").Str != "user" || msgs[6].Get("content.0.image_url.url").Str != "https://fixture.invalid/3" ||
		msgs[6].Get("content.1.text").Str != "orphan" {
		t.Fatalf("media crossed turns: %s", out)
	}
}

func TestResponsesToolOrphanOmissionPreservesPairingAndFiles(t *testing.T) {
	raw := []byte(`  {"input":[
		{"type":"function_call","call_id":"x","name":"see"},
		{"type":"function_call_output","call_id":"x","output":[{"type":"input_image","image_url":"https://fixture.invalid/paired"}]},
		{"type":"function_call_output","call_id":"x","output":[{"type":"input_text","text":"keep"},{"type":"input_image","image_url":"https://fixture.invalid/orphan"},{"type":"input_file","file_id":"doc"}]},
		{"type":"custom_tool_call_output","output":{"type":"image_url","image_url":{"url":"https://fixture.invalid/second"}}},
		{"type":"custom_tool_call_output","output":"[{\"type\":\"input_image\",\"image_url\":\"not-a-url\"}]"},
		{"role":"user","content":[{"type":"input_image","image_url":"https://fixture.invalid/user"}]}
	],"id":9007199254740993}`)
	before := bytes.Clone(raw)
	clean := OmitOrphanToolImages(raw)
	if !bytes.Equal(raw, before) || !gjson.ValidBytes(clean) || !bytes.Equal(clean, OmitOrphanToolImages(clean)) ||
		gjson.GetBytes(clean, "id").Raw != "9007199254740993" {
		t.Fatal("orphan omission changed source bytes, unrelated fields or retry behavior")
	}
	for _, key := range []string{"input.0", "input.1", "input.4", "input.5"} {
		if gjson.GetBytes(clean, key).Raw != gjson.GetBytes(before, key).Raw {
			t.Fatalf("unexpected edit at %s", key)
		}
	}
	chat := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("fixture", clean, true)
	if bytes.Contains(chat, []byte("/orphan")) || bytes.Contains(chat, []byte("/second")) ||
		bytes.Count(chat, []byte(ToolResultImageOmittedText)) != 2 || !bytes.Contains(chat, []byte(`"file_id":"doc"`)) ||
		!bytes.Contains(chat, []byte(`"text":"keep"`)) || !bytes.Contains(chat, []byte("/user")) || !bytes.Contains(chat, []byte("/paired")) {
		t.Fatalf("unexpected standalone output: %s", chat)
	}
}

func TestResponsesToolRelayKeepsStringifiedRecordsOpaque(t *testing.T) {
	for _, value := range []string{
		`{"type":"input_image","image_url":"https://fixture.invalid/1"}`,
		`[{"type":"input_image","image_url":"https://fixture.invalid/1"},"extra"]`,
		`[{"type":"input_image","image_url":"https://fixture.invalid/1"},{"type":"file","file_id":"x"}]`,
		`[{"type":"input_image","image_url":"https://:443/1"}]`,
		`[{"type":"input_image","image_url":"file.png"}]`,
		`[{"type":"input_image","image_url":"data:text/plain;base64,AQ=="}]`,
		`[{"type":"input_image","image_url":"data:image/png;base64,"}]`,
		`[{"type":"image_url","image_url":{"url":"https://fixture.invalid/1","detail":"medium"}}]`,
		`[{"type":"input_image","image_url":"https://fixture.invalid/1"},{"type":"text","text":42}]`,
		"\u00a0" + `[{"type":"input_image","image_url":"https://fixture.invalid/1"}]`,
	} {
		raw := []byte(`{"input":[{"type":"function_call","call_id":"a","name":"view"},{"type":"function_call_output","call_id":"a","output":` + strconv.Quote(value) + `}]}`)
		out := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("model", raw, false)
		if gjson.GetBytes(out, "messages.#").Int() != 2 || gjson.GetBytes(out, "messages.1.content").Str != value {
			t.Fatalf("unexpected decoding of %q: %s", value, out)
		}
	}
}
