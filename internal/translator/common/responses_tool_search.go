package common

import (
	"bytes"
	"strconv"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Client search is a separate operation from hosted web search. Only explicit
// client declarations create a callable function. History can outlive them.
type clientToolSearch struct {
	declaration gjson.Result
	name        string
	history     bool
}

func clientSearchItem(item gjson.Result) bool {
	execution := strings.TrimSpace(item.Get("execution").Str)
	return execution == "" || execution == "client"
}

func inspectToolSearch(root gjson.Result) clientToolSearch {
	var search clientToolSearch
	reserved := make(map[string]bool)
	var scan func(gjson.Result, string, bool)
	scan = func(tools gjson.Result, namespace string, discovered bool) {
		tools.ForEach(func(_, tool gjson.Result) bool {
			name := strings.TrimSpace(tool.Get("name").Str)
			if name == "" {
				name = strings.TrimSpace(tool.Get("function.name").Str)
			}
			qualified := QualifyResponsesToolName(namespace, name)
			switch tool.Get("type").Str {
			case "tool_search":
				if !discovered && tool.Get("execution").Str == "client" && !search.declaration.Exists() {
					search.declaration = tool
				}
			case "namespace":
				scan(tool.Get("tools"), qualified, discovered)
			default:
				if qualified != "" {
					reserved[qualified] = true
					reserved[util.SanitizeFunctionName(qualified)] = true
				}
			}
			return true
		})
	}
	scan(root.Get("tools"), "", false)
	root.Get("input").ForEach(func(_, item gjson.Result) bool {
		switch item.Get("type").Str {
		case "additional_tools":
			scan(item.Get("tools"), "", false)
		case "tool_search_call", "tool_search_output":
			if clientSearchItem(item) {
				search.history = true
				scan(item.Get("tools"), "", true)
			}
		case "function_call", "custom_tool_call":
			reserved[QualifyResponsesToolName(item.Get("namespace").Str, item.Get("name").Str)] = true
		}
		return true
	})
	if search.history || search.declaration.Exists() {
		search.name = "tool_search"
		for suffix := 1; reserved[search.name]; suffix++ {
			search.name = "tool_search_" + strconv.Itoa(suffix)
		}
	}
	return search
}

func (s clientToolSearch) function() []byte {
	tool := []byte(`{"type":"function","name":"","description":"Search for deferred tools and load the matching tools.","parameters":{"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"number"}},"required":["query"],"additionalProperties":false}}`)
	tool, _ = sjson.SetBytes(tool, "name", s.name)
	if d := s.declaration.Get("description").Str; d != "" {
		tool, _ = sjson.SetBytes(tool, "description", d)
	}
	for _, path := range []string{"parameters", "parametersJsonSchema", "input_schema", "function.parameters"} {
		if p := s.declaration.Get(path); p.IsObject() {
			tool, _ = sjson.SetRawBytes(tool, "parameters", []byte(p.Raw))
			break
		}
	}
	return tool
}

func (s clientToolSearch) tools(list gjson.Result, discovered bool) [][]byte {
	var out [][]byte
	list.ForEach(func(_, tool gjson.Result) bool {
		if tool.Get("type").Str == "tool_search" || !discovered && s.declaration.Exists() && tool.Get("defer_loading").Bool() {
			return true
		}
		raw := []byte(tool.Raw)
		if tool.Get("type").Str == "namespace" {
			children := s.tools(tool.Get("tools"), discovered)
			if len(children) == 0 {
				return true
			}
			raw = SetRawArrayItems(raw, "tools", children)
		}
		out = append(out, raw)
		return true
	})
	return out
}

func (s clientToolSearch) historyItem(item gjson.Result) []byte {
	id := item.Get("call_id").Str
	if id == "" {
		id = strings.TrimPrefix(item.Get("id").Str, "tsc_")
	}
	if item.Get("type").Str == "tool_search_call" {
		call := []byte(`{"type":"function_call","call_id":"","name":"","arguments":"{}"}`)
		call, _ = sjson.SetBytes(call, "call_id", id)
		call, _ = sjson.SetBytes(call, "name", s.name)
		args := item.Get("arguments")
		if args.IsObject() || args.Type == gjson.String && strings.TrimSpace(args.Str) != "" {
			call, _ = sjson.SetBytes(call, "arguments", args.String())
		}
		return call
	}
	names := make([]string, 0)
	for _, tool := range ResponsesToolDeclarations(item) {
		if tool.QualifiedName != "" {
			names = append(names, tool.QualifiedName)
		}
	}
	summary := []byte(`{"status":"completed","tools":[]}`)
	if status := item.Get("status").Str; status != "" {
		summary, _ = sjson.SetBytes(summary, "status", status)
	}
	summary, _ = sjson.SetBytes(summary, "tools", names)
	result, _ := sjson.SetBytes([]byte(`{"type":"function_call_output","call_id":"","output":""}`), "call_id", id)
	result, _ = sjson.SetBytes(result, "output", string(summary))
	return result
}

// BridgeResponsesToolSearch adapts the declaration and both halves of the
// replay pair before the provider's ordinary tool grouping and name mapping.
func BridgeResponsesToolSearch(body []byte) []byte {
	if !bytes.Contains(body, []byte("tool_search")) && !bytes.Contains(body, []byte(`\u`)) {
		return body
	}
	root := gjson.Parse(unsafe.String(unsafe.SliceData(body), len(body)))
	search := inspectToolSearch(root)
	if search.name == "" {
		return body
	}
	tools := search.tools(root.Get("tools"), false)
	if search.declaration.Exists() {
		tools = append(tools, search.function())
	}
	input := root.Get("input")
	if input.IsArray() {
		var items, discovered [][]byte
		input.ForEach(func(_, item gjson.Result) bool {
			switch item.Get("type").Str {
			case "additional_tools":
				tools = append(tools, search.tools(item.Get("tools"), false)...)
				return true
			case "tool_search_call", "tool_search_output":
				if clientSearchItem(item) {
					if item.Get("type").Str == "tool_search_output" {
						discovered = append(discovered, search.tools(item.Get("tools"), true)...)
					}
					items = append(items, search.historyItem(item))
					return true
				}
			}
			items = append(items, []byte(item.Raw))
			return true
		})
		tools = append(tools, discovered...)
		body, _ = sjson.SetRawBytes(body, "input", JoinRawArray(items))
	}
	body = SetRawArrayItems(body, "tools", tools)
	if choice := root.Get("tool_choice"); choice.Get("type").Str == "tool_search" && search.declaration.Exists() {
		body, _ = sjson.SetRawBytes(body, "tool_choice", []byte(`{"type":"function","name":"`+search.name+`"}`))
	}
	return body
}
