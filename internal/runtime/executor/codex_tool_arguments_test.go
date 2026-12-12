package executor

import (
	"bytes"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCodexToolArgumentsAtTransport(t *testing.T) {
	const schema = `{"type":"object","properties":{"uniqueItems":{"type":"array","items":{"type":"number","maximum":18446744073709551615},"uniqueItems":true,"default":{"uniqueItems":true}}}}`
	for _, mode := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		t.Run(mode, func(t *testing.T) {
			raw := []byte(`{"input":[{"type":"function_call","call_id":"a","name":"lookup","arguments":" \n"},{"type":"function_call_output","call_id":"a","output":"done"}],"tools":[{"type":"function","name":"lookup","parameters":` + schema + `}],"text":{"format":{"type":"json_schema","name":"out","schema":` + schema + `}}}`)
			for _, source := range []translator.Format{translator.FormatCodex, translator.FormatOpenAIResponse, translator.FormatOpenAI} {
				if source == translator.FormatOpenAI {
					if mode == "compact" {
						continue
					}
					raw = []byte(`{"messages":[{"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"lookup","arguments":" "}}]},{"role":"user","content":"note"},{"role":"tool","tool_call_id":"a","content":"done"}],"tools":[{"type":"function","function":{"name":"lookup","parameters":` + schema + `}}],"response_format":{"type":"json_schema","json_schema":{"name":"out","schema":` + schema + `}}}`)
				}
				before := bytes.Clone(raw)
				body := testCodexRequestControlsWire(t, source, mode, raw, false, nil)
				root := gjson.ParseBytes(body)
				params := root.Get("tools.0.parameters.properties.uniqueItems")
				if !bytes.Equal(raw, before) || params.Get("uniqueItems").Exists() || params.Get("items.maximum").Exists() || !params.Get("default.uniqueItems").Bool() || !root.Get("text.format.schema.properties.uniqueItems.uniqueItems").Bool() || root.Get("input.0.arguments").Str != "{}" || root.Get(`input.#(type=="function_call_output").output`).Str != "done" {
					t.Fatalf("%s: %s", source, body)
				}
			}
		})
	}
}

func TestCodexToolArgumentScope(t *testing.T) {
	raw := []byte(`{"tools":[{"type":"namespace","tools":[{"type":"custom","parameters":{"$defs":{"a":{"uniqueItems":false,"pattern":"\\p{L}","minimum":-9223372036854775808,"maximum":9.223372036854775808e18,"enum":[{"uniqueItems":true},9007199254740993]}}}}]}],"input":[{"type":"additional_tools","tools":[{"type":"function","parameters":{"oneOf":[{"uniqueItems":true}],"pattern":"x"}}]},{"type":"function_call","arguments":""},{"type":"function_call","arguments":null},{"type":"custom_tool_call","input":""},{"type":"function_call","arguments":"invalid"}]}`)
	before := bytes.Clone(raw)
	body := helps.NormalizeCodexToolArguments(raw)
	root := gjson.ParseBytes(body)
	p := root.Get("tools.0.tools.0.parameters.$defs.a")
	if !bytes.Equal(raw, before) || !gjson.ValidBytes(body) || p.Get("pattern").Exists() || p.Get("uniqueItems").Exists() || p.Get("maximum").Exists() || p.Get("minimum").Raw != "-9223372036854775808" || p.Get("enum").Raw != `[{"uniqueItems":true},9007199254740993]` ||
		root.Get("input.0.tools.0.parameters.oneOf.0.uniqueItems").Exists() || root.Get("input.0.tools.0.parameters.pattern").Str != "x" ||
		root.Get("input.1.arguments").Str != "{}" || root.Get("input.2.arguments").Raw != "null" || root.Get("input.3.input").Raw != `""` || root.Get("input.4.arguments").Str != "invalid" {
		t.Fatal(string(body))
	}
	if &helps.NormalizeCodexToolArguments(body)[0] != &body[0] {
		t.Fatal("unchanged arguments copied")
	}
}

func BenchmarkCodexToolArgumentsPlainHistory(b *testing.B) {
	payload := append([]byte(`{"input":[{"role":"user","content":"`), bytes.Repeat([]byte("x"), 1<<20)...)
	payload = append(payload, `"}]}`...)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if &helps.NormalizeCodexToolArguments(payload)[0] != &payload[0] {
			b.Fatal("unchanged history copied")
		}
	}
}

func TestCodexToolArgumentEscapedKeys(t *testing.T) {
	src := []byte(`{"input":[{"type":"function_call","argu\u006dents":""}],"tools":[{"type":"function","parameters":{"type":"array","uniqu\u0065Items":true}}]}`)
	out := helps.NormalizeCodexToolArguments(src)
	if gjson.GetBytes(out, "input.0.arguments").Str != "{}" || gjson.GetBytes(out, "tools.0.parameters.uniqueItems").Exists() {
		t.Fatal(string(out))
	}
}
