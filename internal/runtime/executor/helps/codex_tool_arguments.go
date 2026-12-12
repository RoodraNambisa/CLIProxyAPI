package helps

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
)

// NormalizeCodexToolArguments also handles native, compact and pretranslated
// frames. Only changed arguments and schemas are copied, in wire order.
func NormalizeCodexToolArguments(body []byte) []byte {
	// Scan keys once. Long text, image data and escaped JSON inside text
	// do not require one pass per unsupported keyword.
	if !util.JSONMayContainAnyField(body, "arguments", "uniqueItems", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "pattern", "patternProperties") {
		return body
	}
	// The read-only view is never returned or retained.
	root := gjson.Parse(unsafe.String(unsafe.SliceData(body), len(body)))
	var out []byte
	offset := 0
	replace := func(value gjson.Result, replacement []byte) {
		if out == nil {
			out = make([]byte, 0, len(body)+32)
		}
		out = append(out, body[offset:value.Index]...)
		out = append(out, replacement...)
		offset = value.Index + len(value.Raw)
	}
	var tools func(gjson.Result)
	tools = func(list gjson.Result) {
		if !list.IsArray() {
			return
		}
		list.ForEach(func(_, tool gjson.Result) bool {
			switch tool.Get("type").Str {
			case "namespace":
				tools(tool.Get("tools"))
			case "function", "custom":
				params := tool.Get("parameters")
				if params.IsObject() {
					if normalized := cleanCodexToolSchema(params.Raw); normalized != nil {
						replace(params, normalized)
					}
				}
			}
			return true
		})
	}
	root.ForEach(func(key, value gjson.Result) bool {
		switch key.Str {
		case "tools":
			tools(value)
		case "input":
			if value.IsArray() {
				value.ForEach(func(_, item gjson.Result) bool {
					switch item.Get("type").Str {
					case "function_call":
						if args := item.Get("arguments"); args.Type == gjson.String && strings.TrimSpace(args.Str) == "" {
							replace(args, []byte(`"{}"`))
						}
					case "additional_tools", "tool_search_output":
						tools(item.Get("tools"))
					}
					return true
				})
			}
		}
		return true
	})
	if out == nil {
		return body
	}
	return append(out, body[offset:]...)
}

func cleanCodexToolSchema(raw string) []byte {
	if !strings.Contains(raw, "uniqueItems") && !strings.Contains(raw, `imum"`) && !strings.Contains(raw, `\u`) &&
		!strings.Contains(raw, `\p{`) && !strings.Contains(raw, `\P{`) && !strings.Contains(raw, `\\0`) {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var schema map[string]any
	if dec.Decode(&schema) != nil || !stripCodexToolConstraints(schema) {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if enc.Encode(schema) != nil {
		return nil
	}
	return bytes.TrimSpace(buf.Bytes())
}

// Traverse schema positions only. A property name, example or enum value may
// itself be called uniqueItems, or contain literal JSON that looks like a schema.
func stripCodexToolConstraints(schema map[string]any) bool {
	changed := false
	for k, v := range schema {
		switch k {
		case "uniqueItems":
			delete(schema, k)
			changed = true
		case "pattern":
			if pattern, ok := v.(string); ok && unsupportedCodexPattern(pattern) {
				delete(schema, k)
				changed = true
			}
		case "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum":
			if n, ok := v.(json.Number); ok && oversizedCodexInteger(n.String()) {
				delete(schema, k)
				changed = true
			}
		case "properties", "patternProperties", "$defs", "definitions", "dependentSchemas", "dependencies":
			children, _ := v.(map[string]any)
			for name, child := range children {
				if k == "patternProperties" && unsupportedCodexPattern(name) {
					delete(children, name)
					changed = true
				} else if sub, ok := child.(map[string]any); ok && stripCodexToolConstraints(sub) {
					changed = true
				}
			}
		case "items", "prefixItems", "contains", "additionalProperties", "propertyNames", "unevaluatedProperties", "unevaluatedItems", "additionalItems", "contentSchema", "anyOf", "oneOf", "allOf", "not", "if", "then", "else":
			switch sub := v.(type) {
			case map[string]any:
				changed = stripCodexToolConstraints(sub) || changed
			case []any:
				for _, child := range sub {
					if nested, ok := child.(map[string]any); ok && stripCodexToolConstraints(nested) {
						changed = true
					}
				}
			}
		}
	}
	return changed
}

func unsupportedCodexPattern(pattern string) bool {
	for i := 0; i+1 < len(pattern); i++ {
		if pattern[i] == '\\' {
			i++
			if pattern[i] == '0' || (pattern[i] == 'p' || pattern[i] == 'P') && i+1 < len(pattern) && pattern[i+1] == '{' {
				return true
			}
		}
	}
	return false
}

// Normalize the decimal exponent without converting bounds to floats or
// expanding an attacker-controlled exponent. Fractional bounds stay intact.
func oversizedCodexInteger(raw string) bool {
	negative := strings.HasPrefix(raw, "-")
	s := strings.TrimPrefix(raw, "-")
	var exp int64
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp, _ = strconv.ParseInt(s[i+1:], 10, 64)
		s = s[:i]
	}
	if exp < -int64(len(s)) || strings.Trim(s, "0.") == "" {
		return false
	}
	if exp > int64(len(s))+19 {
		return true
	}
	if i := strings.IndexByte(s, '.'); i >= 0 {
		exp -= int64(len(s) - i - 1)
		s = s[:i] + s[i+1:]
	}
	digits := strings.Trim(s, "0")
	exp += int64(len(s) - len(strings.TrimRight(s, "0")))
	if exp < 0 {
		return false
	}
	if length := int64(len(digits)) + exp; length != 19 {
		return length > 19
	}
	bound := "9223372036854775807"
	if negative {
		bound = "9223372036854775808"
	}
	return digits+strings.Repeat("0", int(exp)) > bound
}
