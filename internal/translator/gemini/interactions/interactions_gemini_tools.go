package interactions

import (
	"strings"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func firstNonNullPath(root gjson.Result, paths []string) gjson.Result {
	for _, path := range paths {
		if value := root.Get(path); value.Exists() && value.Type != gjson.Null {
			return value
		}
	}
	return gjson.Result{}
}

func firstObjectPath(root gjson.Result, paths []string) gjson.Result {
	for _, path := range paths {
		if value := root.Get(path); value.Exists() && value.IsObject() {
			return value
		}
	}
	return gjson.Result{}
}

var geminiBuiltinFields = [][2]string{
	{"url_context", "urlContext"}, {"code_execution", "codeExecution"}, {"google_search", "googleSearch"},
}

func copyGeminiToolsToInteractions(out []byte, root gjson.Result) []byte {
	tools := root.Get("tools")
	if !tools.Exists() {
		return out
	}
	var items [][]byte
	for _, tool := range tools.Array() {
		before := len(items)
		for _, pair := range geminiBuiltinFields {
			if cfg := firstObjectPath(tool, []string{pair[1], pair[0]}); cfg.Exists() {
				entry, _ := sjson.SetBytes([]byte(`{}`), "type", pair[0])
				cfg.ForEach(func(k, v gjson.Result) bool {
					if k.Str != "type" {
						entry, _ = sjson.SetRawBytes(entry, gjson.Escape(toSnakeCase(k.Str)), []byte(v.Raw))
					}
					return true
				})
				items = append(items, entry)
			}
		}
		decls := firstNonNullPath(tool, []string{"functionDeclarations", "function_declarations"}).Array()
		if tool.Get("name").Exists() {
			decls = []gjson.Result{tool}
		}
		for _, decl := range decls {
			if decl.Get("name").String() == "" {
				continue
			}
			entry, _ := sjson.SetBytes([]byte(`{"type":"function"}`), "name", decl.Get("name").String())
			if desc := decl.Get("description"); desc.Exists() {
				entry, _ = sjson.SetBytes(entry, "description", desc.String())
			}
			if params := firstNonNullPath(decl, []string{"parametersJsonSchema", "parameters_json_schema", "parameters"}); params.Exists() {
				entry, _ = sjson.SetRawBytes(entry, "parameters", []byte(translatorcommon.NormalizeInteractionsSchema(params)))
			}
			items = append(items, entry)
		}
		if len(items) == before {
			items = append(items, []byte(tool.Raw))
		}
	}
	if !tools.IsArray() || len(items) == 0 {
		out, _ = sjson.SetRawBytes(out, "tools", []byte(tools.Raw))
		return out
	}
	return translatorcommon.SetRawArrayItems(out, "tools", items)
}

// Gemini's two parameter carriers are mutually exclusive. Only a wrapped,
// native Protobuf declaration can keep its parameters field.
func geminiDeclaration(decl gjson.Result, wrapped bool) []byte {
	if !decl.IsObject() {
		return []byte(decl.Raw)
	}
	out := []byte(decl.Raw)
	keys := []string{"parametersJsonSchema", "parameters_json_schema", "parameters"}
	if !wrapped {
		out, _ = sjson.SetBytes([]byte(`{}`), "name", decl.Get("name").String())
		if desc := decl.Get("description"); desc.Exists() {
			out, _ = sjson.SetBytes(out, "description", desc.String())
		}
		keys = []string{"parameters", "parametersJsonSchema", "parameters_json_schema"}
	}
	params := firstNonNullPath(decl, keys)
	proto := wrapped && !firstNonNullPath(decl, keys[:2]).Exists() && translatorcommon.IsGeminiProtobufSchema(params)
	if wrapped {
		for _, key := range keys {
			if decl.Get(key).Exists() && !(proto && key == "parameters") {
				out, _ = sjson.DeleteBytes(out, key)
			}
		}
	}
	if !proto && params.Exists() {
		out, _ = sjson.SetRawBytes(out, "parametersJsonSchema", []byte(translatorcommon.NormalizeInteractionsSchema(params)))
	}
	return out
}

func copyInteractionsTools(out []byte, root gjson.Result) []byte {
	tools := root.Get("tools")
	if !tools.Exists() {
		return out
	}
	if !tools.IsArray() {
		out, _ = sjson.SetRawBytes(out, "tools", []byte(tools.Raw))
		return out
	}
	var entries [][]byte
	for _, tool := range tools.Array() {
		if !tool.IsObject() {
			continue
		}
		kind := tool.Get("type").String()
		decls := firstNonNullPath(tool, []string{"functionDeclarations", "function_declarations"})
		entry := []byte(tool.Raw)
		if decls.IsArray() {
			var functions [][]byte
			for _, decl := range decls.Array() {
				functions = append(functions, geminiDeclaration(decl, true))
			}
			entry, _ = sjson.DeleteBytes(entry, "type")
			entry, _ = sjson.DeleteBytes(entry, "function_declarations")
			entry, _ = sjson.SetRawBytes(entry, "functionDeclarations", translatorcommon.JoinRawArray(functions))
		} else if tool.Get("name").Exists() && !translatorcommon.IsInteractionsBuiltinToolName(kind) {
			entry = translatorcommon.SetRawArrayItems([]byte(`{}`), "functionDeclarations", [][]byte{geminiDeclaration(tool, false)})
		}
		if kind == "web_search" {
			kind = "google_search"
		}
		for _, pair := range geminiBuiltinFields {
			aliases := []string{pair[0], pair[1]}
			if pair[0] == "google_search" {
				aliases = append(aliases, "web_search")
			}
			cfg := firstObjectPath(tool, aliases)
			if kind == pair[0] && !decls.IsArray() {
				entry = []byte(`{}`)
				if !cfg.Exists() {
					cfg = gjson.Parse(`{}`)
				}
			}
			if cfg.Exists() {
				entry, _ = sjson.DeleteBytes(entry, pair[0])
				if pair[0] == "google_search" {
					entry, _ = sjson.DeleteBytes(entry, "web_search")
				}
				entry, _ = sjson.SetRawBytes(entry, pair[1], []byte(cfg.Raw))
			}
		}
		entries = append(entries, entry)
	}
	return translatorcommon.SetRawArrayItems(out, "tools", entries)
}

func copyGeminiToolConfigToInteractions(out []byte, root gjson.Result) []byte {
	cfg := firstObjectPath(root, []string{"toolConfig.functionCallingConfig", "toolConfig.function_calling_config", "tool_config.functionCallingConfig", "tool_config.function_calling_config"})
	if !cfg.Exists() {
		return out
	}
	mode := cfg.Get("mode")
	raw := mode.String()
	if mode.Type == gjson.Number {
		raw = mode.Raw
	}
	var tc translatorcommon.InteractionsToolChoice
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "", "MODE_UNSPECIFIED", "0":
	case "AUTO", "1":
		tc.Mode = "auto"
	case "ANY", "2":
		tc.Mode = "any"
	case "NONE", "3":
		tc.Mode = "none"
	case "VALIDATED", "4":
		tc.Mode = "validated"
	default:
		return out
	}
	names := firstNonNullPath(cfg, []string{"allowedFunctionNames", "allowed_function_names"})
	if names.IsArray() {
		for _, name := range names.Array() {
			if name.Type == gjson.String && strings.TrimSpace(name.Str) != "" {
				tc.AllowedTools = append(tc.AllowedTools, strings.TrimSpace(name.Str))
			}
		}
	}
	if tc.Mode == "" && len(tc.AllowedTools) == 0 {
		return out
	}
	out, _ = sjson.DeleteBytes(out, "generation_config.tool_choice")
	return translatorcommon.SetInteractionsToolChoice(out, tc)
}
