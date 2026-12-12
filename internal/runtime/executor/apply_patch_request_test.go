package executor

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestApplyPatchRequestAcrossProviders(t *testing.T) {
	raw := []byte(`{"input":[{"type":"additional_tools","tools":[{"type":"namespace","name":"functions","tools":[{"type":"custom","name":"apply_patch","format":{"definition":"fixture grammar"}}]}]},{"type":"custom_tool_call","namespace":"functions","name":"apply_patch","input":"*** Begin Patch\n*** End Patch","call_id":"a"},{"type":"custom_tool_call_output","call_id":"a","output":"ok"}]}`)
	for _, to := range []translator.Format{translator.FormatOpenAI, translator.FormatGemini, translator.FormatClaude} {
		body := translator.TranslateRequest(translator.FormatOpenAIResponse, to, "fixture", raw, false)
		tools := gjson.GetBytes(body, "tools").Raw
		for _, want := range []string{"fixture grammar", "functions__apply_patch", `"additionalProperties":false`, `"required":["input"]`} {
			if !strings.Contains(tools, want) {
				t.Fatal(tools)
			}
		}
	}
	chat := []byte(`{"tools":[{"type":"custom","name":"apply_patch"}],"messages":[{"role":"assistant","tool_calls":[{"type":"function","id":"x","function":{"name":"apply_patch","arguments":"{\"input\":\"patch\\ntext\"}"}},{"type":"custom","id":"y","custom":{"name":"apply_patch","input":"{\"input\":\"raw\"}"}}]}]}`)
	wire := testCodexRequestControlsWire(t, translator.FormatOpenAI, "http", chat, false, nil)
	if gjson.GetBytes(wire, "input.0.input").Str != "patch\ntext" || gjson.GetBytes(wire, "input.1.input").Str != `{"input":"raw"}` {
		t.Fatal(string(wire))
	}
}
