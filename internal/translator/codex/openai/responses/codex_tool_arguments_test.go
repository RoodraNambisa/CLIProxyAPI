package responses

import (
	"bytes"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesBlankFunctionArguments(t *testing.T) {
	body := []byte(`{"input":[{"type":"function_call","arguments":" \t"},{"type":"function_call","arguments":null},{"type":"function_call","arguments":{"x":1}},{"type":"function_call"},{"type":"custom_tool_call","input":""},{"type":"function_call","arguments":" x "},{"type":"message","role":"system","content":"unchanged"}]}`)
	before := bytes.Clone(body)
	for _, out := range [][]byte{ConvertOpenAIResponsesRequestToCodex("model", body, true), convertOpenAIResponsesRequestToCodexFallback(body)} {
		if !bytes.Equal(body, before) || gjson.GetBytes(out, "input").Raw != `[{"type":"function_call","arguments":"{}"},{"type":"function_call","arguments":null},{"type":"function_call","arguments":{"x":1}},{"type":"function_call"},{"type":"custom_tool_call","input":""},{"type":"function_call","arguments":" x "},{"type":"message","role":"developer","content":"unchanged"}]` {
			t.Fatal(string(out))
		}
	}
}
