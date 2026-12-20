package common

import (
	"testing"

	"github.com/tidwall/gjson"
)

func TestSetOpenAIToolsPreservesEnvelopeAndOrder(t *testing.T) {
	raw := []byte(`{"tools":[{"url_context":{}},{"type":"function","function":{"name":"show","strict":true}},{"google_search":{}},{"code_execution":{}},{"type":"function","function":{"name":"read","parameters":{"type":"object","required":["file"]}}}]}`)
	for _, path := range []string{"request.tools", "tools"} {
		out := SetOpenAITools([]byte(`{"model":"keep"}`), raw, path)
		tools := gjson.GetBytes(out, path)
		if gjson.GetBytes(out, "model").String() != "keep" || tools.Get("#").Int() != 4 || !tools.Get("1.googleSearch").Exists() || !tools.Get("2.codeExecution").Exists() || !tools.Get("3.urlContext").Exists() {
			t.Fatalf("%s: %s", path, out)
		}
		fns := tools.Get("0.functionDeclarations")
		if fns.Get("0.name").String() != "show" || fns.Get("0.strict").Exists() || fns.Get("0.parametersJsonSchema.properties").Raw != "{}" || fns.Get("1.parametersJsonSchema.required.0").String() != "file" {
			t.Fatalf("tool schemas: %s", fns.Raw)
		}
	}
}

func TestIndexOpenAIToolMessagesPreservesLastOutput(t *testing.T) {
	messages := gjson.Parse(`[{"role":"tool","tool_call_id":"a","content":"old"},{"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"show"}}]},{"role":"tool","tool_call_id":"a","content":[1]}]`).Array()
	names, outputs := map[string]string{}, map[string]string{}
	IndexOpenAIToolMessages(messages, names, outputs)
	if names["a"] != "show" || outputs["a"] != "[1]" {
		t.Fatalf("%v %v", names, outputs)
	}
}
