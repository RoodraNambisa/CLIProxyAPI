package common

import (
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// NormalizeDeclarations rewrites only changed declarations, in wire order.
// A large conversation is copied at most once regardless of tool count.
func NormalizeDeclarations(body []byte, path string) []byte {
	tools := gjson.GetBytes(body, path)
	if !tools.IsArray() {
		return body
	}
	var out []byte
	offset := 0
	valid := true
	tools.ForEach(func(_, tool gjson.Result) bool {
		if !tool.IsObject() {
			return true
		}
		tool.ForEach(func(key, list gjson.Result) bool {
			if !list.IsArray() || (key.Str != "functionDeclarations" && key.Str != "function_declarations") {
				return true
			}
			list.ForEach(func(_, decl gjson.Result) bool {
				item := normalizeDeclaration(decl, key.Str == "function_declarations")
				if item == "" {
					return true
				}
				end := decl.Index + len(decl.Raw)
				if decl.Index < offset || end > len(body) || string(body[decl.Index:end]) != decl.Raw {
					valid = false
					return false
				}
				if out == nil {
					out = make([]byte, 0, len(body)+len(tools.Raw)/4+32)
				}
				out = append(out, body[offset:decl.Index]...)
				out = append(out, item...)
				offset = end
				return true
			})
			return valid
		})
		return valid
	})
	if out == nil || !valid {
		return body
	}
	return append(out, body[offset:]...)
}

// Preserve the original field spelling and prefer explicit JSON Schema
// over legacy parameters. Leave literal data and property names alone.
func normalizeDeclaration(decl gjson.Result, snake bool) string {
	if !decl.IsObject() {
		return ""
	}
	key, alternate := "parametersJsonSchema", "parameters_json_schema"
	if snake {
		key, alternate = alternate, key
	}
	current, other, legacy := decl.Get(key), decl.Get(alternate), decl.Get("parameters")
	schema := current
	if !schema.IsObject() && other.IsObject() {
		key, alternate = alternate, key
		schema = other
	}
	if !schema.IsObject() {
		schema = legacy
	}
	if !schema.IsObject() {
		return ""
	}
	normalized := translatorcommon.NormalizeGeminiSchemaTypes(schema)
	if !legacy.Exists() && (!current.Exists() || !other.Exists()) && normalized == schema.Raw {
		return ""
	}
	value, _ := sjson.SetRaw(decl.Raw, key, normalized)
	if legacy.Exists() {
		value, _ = sjson.Delete(value, "parameters")
	}
	if decl.Get(alternate).Exists() {
		value, _ = sjson.Delete(value, alternate)
	}
	return value
}
