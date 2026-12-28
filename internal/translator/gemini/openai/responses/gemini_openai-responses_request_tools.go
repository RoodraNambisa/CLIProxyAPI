package responses

import (
	"encoding/json"
	"strings"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	geminicommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func responsesCallName(item gjson.Result) string {
	namespace := strings.TrimSpace(item.Get("namespace").String())
	name := strings.TrimSpace(item.Get("name").String())
	return util.SanitizeFunctionName(translatorcommon.QualifyResponsesToolName(namespace, name))
}

// Pair only contiguous runs of calls and results. The last result for a
// matched ID wins within a run, while unmatched results keep their order.
func pairResponsesToolHistory(items []gjson.Result) []gjson.Result {
	var ordered []gjson.Result
	copied := 0
	for i := 0; i < len(items); {
		start := i
		for i < len(items) {
			kind := items[i].Get("type").String()
			if kind != "function_call" && kind != "custom_tool_call" {
				break
			}
			i++
		}
		if i == start {
			i++
			continue
		}
		calls := items[start:i]
		resultStart := i
		for i < len(items) {
			kind := items[i].Get("type").String()
			if kind != "function_call_output" && kind != "custom_tool_call_output" {
				break
			}
			i++
		}
		if i == resultStart {
			continue
		}
		if ordered == nil {
			ordered = make([]gjson.Result, 0, len(items))
		}
		ordered = append(ordered, items[copied:start]...)
		results := items[resultStart:i]
		byID := make(map[string]gjson.Result, len(results))
		for _, result := range results {
			byID[result.Get("call_id").String()] = result
		}
		for _, call := range calls {
			ordered = append(ordered, call)
			id := call.Get("call_id").String()
			if result, ok := byID[id]; ok {
				ordered = append(ordered, result)
				delete(byID, id)
			}
		}
		for _, result := range results {
			if _, unmatched := byID[result.Get("call_id").String()]; unmatched {
				ordered = append(ordered, result)
			}
		}
		copied = i
	}
	if ordered == nil {
		return items
	}
	return append(ordered, items[copied:]...)
}

// Pairing preserves relative call order. A result uses the first call with
// the same ID anywhere in the history, even one following the result.
func indexResponsesCallNames(items []gjson.Result) map[string]string {
	names := make(map[string]string)
	for _, item := range items {
		kind := item.Get("type").String()
		if kind != "function_call" && kind != "custom_tool_call" {
			continue
		}
		id := item.Get("call_id").String()
		if _, found := names[id]; !found {
			names[id] = responsesCallName(item)
		}
	}
	return names
}

func appendResponsesCall(out []byte, item gjson.Result, kind string) []byte {
	call := []byte(`{"functionCall":{"name":"","args":{}}}`)
	call, _ = sjson.SetBytes(call, "functionCall.name", responsesCallName(item))
	if value := geminicommon.CallSignature(item); value != "" {
		call, _ = sjson.SetBytes(call, "thoughtSignature", value)
	} else if !item.Get("extra_content.google.thought_signature").Exists() {
		call, _ = sjson.SetBytes(call, "thoughtSignature", geminiResponsesThoughtSignature)
	}
	call, _ = sjson.SetBytes(call, "functionCall.id", item.Get("call_id").String())
	if kind == "custom_tool_call" {
		call, _ = sjson.SetBytes(call, "functionCall.args.input", item.Get("input").String())
	} else if args := item.Get("arguments").String(); args != "" {
		call, _ = sjson.SetRawBytes(call, "functionCall.args", []byte(gjson.Parse(args).Raw))
	}
	turn, _ := sjson.SetRawBytes([]byte(`{"role":"model","parts":[]}`), "parts.-1", call)
	out, _ = sjson.SetRawBytes(out, "contents.-1", turn)
	return out
}

func appendResponsesCallOutput(out []byte, item gjson.Result, names map[string]string) []byte {
	id := item.Get("call_id").String()
	name, found := names[id]
	if !found {
		name = "unknown"
	}
	response := []byte(`{"functionResponse":{"name":"","response":{}}}`)
	response, _ = sjson.SetBytes(response, "functionResponse.name", name)
	response, _ = sjson.SetBytes(response, "functionResponse.id", id)

	// Preserve structured results without converting large integers through
	// float64. A string only becomes JSON when it contains an object or array.
	const path = "functionResponse.response.result"
	value := item.Get("output")
	if value.Exists() && value.Type != gjson.String && value.Type != gjson.Null && json.Valid([]byte(value.Raw)) {
		response, _ = sjson.SetRawBytes(response, path, []byte(value.Raw))
	} else if value.Str != "" && value.Str != "null" {
		parsed := gjson.Parse(value.Str)
		if parsed.Type == gjson.JSON && json.Valid([]byte(parsed.Raw)) {
			response, _ = sjson.SetRawBytes(response, path, []byte(parsed.Raw))
		} else {
			response, _ = sjson.SetBytes(response, path, value.Str)
		}
	}
	turn, _ := sjson.SetRawBytes([]byte(`{"role":"function","parts":[]}`), "parts.-1", response)
	out, _ = sjson.SetRawBytes(out, "contents.-1", turn)
	return out
}

func appendResponsesTools(out []byte, root gjson.Result) []byte {
	var tools []byte
	for _, declaration := range translatorcommon.ResponsesToolDeclarations(root) {
		tool := declaration.Tool
		kind := tool.Get("type").String()
		if kind != "function" && kind != "custom" {
			continue
		}
		decl := []byte(`{"name":"","description":"","parametersJsonSchema":{}}`)
		if name := tool.Get("name"); name.Exists() {
			decl, _ = sjson.SetBytes(decl, "name", util.SanitizeFunctionName(name.String()))
		}
		if desc := tool.Get("description"); desc.Exists() {
			decl, _ = sjson.SetBytes(decl, "description", desc.String())
		}
		if kind == "custom" {
			description, schema := translatorcommon.CustomToolContract(tool, declaration.Name)
			if declaration.Name == "apply_patch" {
				decl, _ = sjson.SetBytes(decl, "description", description)
			}
			decl, _ = sjson.SetRawBytes(decl, "parametersJsonSchema", schema)
		} else if params := tool.Get("parameters"); params.Exists() {
			decl, _ = sjson.SetRawBytes(decl, "parametersJsonSchema", []byte(params.Raw))
		}
		if tools == nil {
			tools = []byte(`[{"functionDeclarations":[]}]`)
		}
		tools, _ = sjson.SetRawBytes(tools, "0.functionDeclarations.-1", decl)
	}
	if len(tools) > 0 {
		out, _ = sjson.SetRawBytes(out, "tools", tools)
	}
	return out
}

func applyResponsesToolChoice(out []byte, choice gjson.Result) []byte {
	const mode = "toolConfig.functionCallingConfig.mode"
	switch choice.String() {
	case "auto":
		out, _ = sjson.SetBytes(out, mode, "AUTO")
	case "none":
		out, _ = sjson.SetBytes(out, mode, "NONE")
	case "required":
		out, _ = sjson.SetBytes(out, mode, "ANY")
	default:
		kind := choice.Get("type").String()
		if kind != "function" && kind != "custom" {
			return out
		}
		name := choice.Get("name").String()
		if name == "" {
			name = choice.Get("function.name").String()
		}
		name = strings.TrimSpace(name)
		if name != "" {
			namespace := strings.TrimSpace(choice.Get("namespace").String())
			name = util.SanitizeFunctionName(translatorcommon.QualifyResponsesToolName(namespace, name))
			out, _ = sjson.SetBytes(out, mode, "ANY")
			out, _ = sjson.SetBytes(out, "toolConfig.functionCallingConfig.allowedFunctionNames", []string{name})
		}
	}
	return out
}
