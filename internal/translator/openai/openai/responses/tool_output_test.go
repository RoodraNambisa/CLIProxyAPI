package responses

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesToolOutputsRetainMultimodalContent(t *testing.T) {
	const output = `[{"type":"input_text","text":"before"},{"type":"input_image","image_url":"https://fixture.invalid/image.png","detail":"original"},{"type":"output_text","text":"after"},{"unknown":{"n":9007199254740993}},"tail"]`
	for _, kind := range []string{"function_call", "custom_tool_call"} {
		for _, encoded := range []bool{false, true} {
			for _, stream := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/encoded=%t/stream=%t", kind, encoded, stream), func(t *testing.T) {
					value := output
					if encoded {
						value = strconv.Quote(value)
					}
					request := []byte(fmt.Sprintf(`{"input":[{"type":%q,"name":"tool","call_id":"call_fixture","arguments":"{}","input":"fixture"},{"type":%q,"call_id":"call_fixture","output":%s}]}`, kind, kind+"_output", value))
					before := bytes.Clone(request)
					got := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("model", request, stream)
					messages := gjson.GetBytes(got, "messages").Array()
					if len(messages) < 2 || messages[1].Get("role").Str != "tool" || messages[1].Get("tool_call_id").Str != "call_fixture" || messages[1].Get("content").Type != gjson.String {
						t.Fatalf("tool lost its pairing or string content: %s", got)
					}
					if encoded {
						// Mixed JSON records are ambiguous when returned as a string.
						if len(messages) != 2 || messages[1].Get("content").Str != output {
							t.Fatalf("stringified business JSON changed: %s", got)
						}
					} else {
						want := "before\nafter\n" + `{"unknown":{"n":9007199254740993}}` + "\ntail"
						if len(messages) != 3 || messages[1].Get("content").Str != want || messages[2].Get("role").Str != "user" ||
							messages[2].Get("content.1.image_url.url").Str != "https://fixture.invalid/image.png" || messages[2].Get("content.1.image_url.detail").Str != "high" {
							t.Fatalf("tool text, unknown fields or relayed image changed: %s", got)
						}
					}
					if !bytes.Equal(request, before) {
						t.Fatal("conversion mutated source request")
					}
				})
			}
		}
	}
}

func TestResponsesToolOutputKeepsLegacyTextAndBusinessJSON(t *testing.T) {
	for _, fixture := range []struct{ raw, want string }{
		{`[{"type":"input_text","text":"a"},{"type":"output_text","text":"b"}]`, "ab"},
		{`"plain"`, "plain"},
		{strconv.Quote(`{"business":{"type":"input_image","image_url":"https://fixture.invalid/image"}}`), `{"business":{"type":"input_image","image_url":"https://fixture.invalid/image"}}`},
		{strconv.Quote(`[{"type":"input_image","image_url":123}]`), `[{"type":"input_image","image_url":123}]`},
	} {
		request := []byte(`{"input":[{"type":"custom_tool_call_output","call_id":"fixture","output":` + fixture.raw + `}]}`)
		got := ConvertOpenAIResponsesRequestToOpenAIChatCompletions("model", request, false)
		if content := gjson.GetBytes(got, "messages.0.content"); content.Type != gjson.String || content.String() != fixture.want {
			t.Fatal("non-multimodal output changed from existing text behavior")
		}
	}
}
