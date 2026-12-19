package common

import (
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// InteractionsToolChoice is the canonical representation of the official Google
// Interactions API ToolChoiceConfig:
//   - ToolChoiceType string: "auto" | "any" | "none" | "validated"
//   - AllowedTools object: {"allowed_tools": {"mode": ..., "tools": [...]}}
type InteractionsToolChoice struct {
	Mode         string
	AllowedTools []string
	HasWhitelist bool
}

// ToolChoiceTransformOutcome controls how a transformed tool reference is handled.
type ToolChoiceTransformOutcome int

const (
	// ToolChoiceKeep keeps the mapped tool name in the tool choice.
	ToolChoiceKeep ToolChoiceTransformOutcome = iota
	// ToolChoiceOmit drops the tool because it was stripped by provider-specific
	// tool filtering (e.g. Devin); omitting all targeted tools omits tool_choice.
	ToolChoiceOmit
	// ToolChoiceReject drops the tool because it does not match any winning
	// declared tool identity; rejecting all targeted tools fails closed to "none".
	ToolChoiceReject
)

// NormalizeInteractionsToolChoiceMode normalizes Interactions/OpenAI/Claude
// tool-choice mode strings into official Google Interactions ToolChoiceType
// values ("auto", "any", "none", "validated"). Empty input returns ("", true)
// so callers can distinguish omitted modes from unknown ones ("", false).
func NormalizeInteractionsToolChoiceMode(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return "", true
	case "auto":
		return "auto", true
	case "any", "required":
		return "any", true
	case "none":
		return "none", true
	case "validated":
		return "validated", true
	default:
		return "", false
	}
}

// IsInteractionsBuiltinToolName reports whether name matches an Interactions
// built-in tool type rather than a user-declared function tool.
func IsInteractionsBuiltinToolName(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "google_search", "web_search", "url_context", "code_execution", "google_maps", "file_search", "computer_use", "mcp_server":
		return true
	default:
		return false
	}
}

// IsOpenAIResponsesHostedToolType reports whether toolType identifies a native
// OpenAI Responses / Codex hosted tool rather than a Google-only Interactions
// built-in or user-declared function.
func IsOpenAIResponsesHostedToolType(toolType string) bool {
	normalized := strings.ToLower(strings.TrimSpace(toolType))
	if normalized == "" {
		return false
	}
	if strings.HasPrefix(normalized, "web_search_preview") {
		return true
	}
	switch normalized {
	case "web_search", "file_search", "code_interpreter", "computer_use", "computer_use_preview", "image_generation", "mcp", "tool_search", "local_shell", "shell", "apply_patch":
		return true
	default:
		return false
	}
}

// FindInteractionsToolChoice locates tool_choice on an Interactions request,
// preferring the official generation_config.tool_choice location with camelCase
// and top-level compatibility fallbacks.
func FindInteractionsToolChoice(root gjson.Result) gjson.Result {
	for _, path := range []string{
		"generation_config.tool_choice",
		"generation_config.toolChoice",
		"generationConfig.tool_choice",
		"generationConfig.toolChoice",
		"tool_choice",
		"toolChoice",
	} {
		if value := root.Get(path); value.Exists() && value.Type != gjson.Null {
			return value
		}
	}
	return gjson.Result{}
}

// MapAllowedTools returns a copy of tc with every AllowedTools entry mapped
// through fn, dropping empty entries and preserving first-seen deduplicated order.
func (tc InteractionsToolChoice) MapAllowedTools(fn func(string) string) InteractionsToolChoice {
	if fn == nil || len(tc.AllowedTools) == 0 {
		return tc
	}
	mapped := make([]string, 0, len(tc.AllowedTools))
	seen := make(map[string]struct{}, len(tc.AllowedTools))
	for _, name := range tc.AllowedTools {
		next := fn(name)
		if strings.TrimSpace(next) == "" {
			continue
		}
		if _, exists := seen[next]; exists {
			continue
		}
		seen[next] = struct{}{}
		mapped = append(mapped, next)
	}
	tc.AllowedTools = mapped
	return tc
}

// ParseInteractionsToolChoice parses both official Interactions ToolChoiceConfig
// and legacy OpenAI/Claude/hosted-tool tool_choice shapes into a canonical
// InteractionsToolChoice.
func ParseInteractionsToolChoice(toolChoice gjson.Result) (InteractionsToolChoice, bool) {
	return ParseOpenAIToolChoiceToInteractionsWithOutcome(toolChoice, nil)
}

// ParseOpenAIToolChoiceToInteractionsWithOutcome parses OpenAI/Claude/Interactions
// tool_choice values while distinguishing provider-stripped tools (ToolChoiceOmit)
// from identity-mismatched declarations (ToolChoiceReject -> fail closed to "none").
func ParseOpenAIToolChoiceToInteractionsWithOutcome(toolChoice gjson.Result, transform func(toolType, ns, name string) (string, ToolChoiceTransformOutcome)) (InteractionsToolChoice, bool) {
	if !toolChoice.Exists() || toolChoice.Type == gjson.Null {
		return InteractionsToolChoice{}, false
	}
	if toolChoice.Type == gjson.String {
		mode, ok := NormalizeInteractionsToolChoiceMode(toolChoice.String())
		if !ok || mode == "" {
			return InteractionsToolChoice{}, false
		}
		return InteractionsToolChoice{Mode: mode}, true
	}
	if !toolChoice.IsObject() {
		return InteractionsToolChoice{}, false
	}

	applyTransform := func(toolType, ns, name string) (string, ToolChoiceTransformOutcome) {
		toolType = strings.ToLower(strings.TrimSpace(toolType))
		ns = strings.TrimSpace(ns)
		if strings.TrimSpace(name) == "" {
			return "", ToolChoiceReject
		}
		if transform != nil {
			mapped, outcome := transform(toolType, ns, name)
			if outcome != ToolChoiceKeep || strings.TrimSpace(mapped) == "" {
				if outcome == ToolChoiceKeep {
					return "", ToolChoiceReject
				}
				return "", outcome
			}
			return mapped, ToolChoiceKeep
		}
		return name, ToolChoiceKeep
	}

	toolType := strings.ToLower(strings.TrimSpace(toolChoice.Get("type").String()))
	nestedAllowed := firstExistingResult(toolChoice.Get("allowed_tools"), toolChoice.Get("allowedTools"))
	if (nestedAllowed.Exists() && nestedAllowed.IsObject()) || toolType == "allowed_tools" {
		container := toolChoice
		if nestedAllowed.Exists() && nestedAllowed.IsObject() {
			container = nestedAllowed
		}
		mode := ""
		if modeRes := container.Get("mode"); modeRes.Exists() && modeRes.Type != gjson.Null {
			if modeRes.Type != gjson.String {
				return InteractionsToolChoice{}, false
			}
			var ok bool
			mode, ok = NormalizeInteractionsToolChoiceMode(modeRes.String())
			if !ok {
				return InteractionsToolChoice{}, false
			}
		}

		toolsRes := container.Get("tools")
		hasToolsArray := toolsRes.Exists() && toolsRes.IsArray()
		var allowed []string
		seen := make(map[string]struct{})
		omittedAny := false
		rejectedAny := false
		if hasToolsArray {
			toolsRes.ForEach(func(_, entry gjson.Result) bool {
				entryType, ns, name := extractToolChoiceRef(entry)
				if name == "" {
					rejectedAny = true
					return true
				}
				mapped, outcome := applyTransform(entryType, ns, name)
				switch outcome {
				case ToolChoiceOmit:
					omittedAny = true
					return true
				case ToolChoiceReject:
					rejectedAny = true
					return true
				}
				if _, exists := seen[mapped]; exists {
					return true
				}
				seen[mapped] = struct{}{}
				allowed = append(allowed, mapped)
				return true
			})
		}

		if mode == "none" {
			return InteractionsToolChoice{Mode: "none"}, true
		}
		if len(allowed) > 0 {
			if mode == "" {
				mode = "auto"
			}
			return InteractionsToolChoice{
				Mode:         mode,
				AllowedTools: allowed,
				HasWhitelist: true,
			}, true
		}
		if rejectedAny {
			return InteractionsToolChoice{Mode: "none", HasWhitelist: true}, true
		}
		if omittedAny {
			return InteractionsToolChoice{}, false
		}
		if hasToolsArray {
			return InteractionsToolChoice{Mode: "none", HasWhitelist: true}, true
		}
		if mode != "" {
			return InteractionsToolChoice{Mode: mode}, true
		}
		return InteractionsToolChoice{}, false
	}

	switch toolType {
	case "none":
		return InteractionsToolChoice{Mode: "none"}, true
	case "auto":
		return InteractionsToolChoice{Mode: "auto"}, true
	case "any", "required":
		return InteractionsToolChoice{Mode: "any"}, true
	case "validated":
		return InteractionsToolChoice{Mode: "validated"}, true
	case "function", "tool", "custom":
		entryType, ns, name := extractToolChoiceRef(toolChoice)
		if name == "" {
			return InteractionsToolChoice{}, false
		}
		mapped, outcome := applyTransform(entryType, ns, name)
		switch outcome {
		case ToolChoiceOmit:
			return InteractionsToolChoice{}, false
		case ToolChoiceReject:
			return InteractionsToolChoice{Mode: "none", HasWhitelist: true}, true
		}
		return InteractionsToolChoice{
			Mode:         "any",
			AllowedTools: []string{mapped},
			HasWhitelist: true,
		}, true
	default:
		if IsOpenAIResponsesHostedToolType(toolType) || IsInteractionsBuiltinToolName(toolType) {
			mapped, outcome := applyTransform(toolType, "", toolType)
			switch outcome {
			case ToolChoiceOmit:
				return InteractionsToolChoice{}, false
			case ToolChoiceReject:
				return InteractionsToolChoice{Mode: "none", HasWhitelist: true}, true
			}
			return InteractionsToolChoice{
				Mode:         "any",
				AllowedTools: []string{mapped},
				HasWhitelist: true,
			}, true
		}
		return InteractionsToolChoice{}, false
	}
}

func extractToolChoiceRef(entry gjson.Result) (entryType string, ns string, name string) {
	if entry.Type == gjson.String {
		if strings.TrimSpace(entry.String()) == "" {
			return "", "", ""
		}
		return "", "", entry.String()
	}
	if !entry.IsObject() {
		return "", "", ""
	}
	entryType = strings.ToLower(strings.TrimSpace(entry.Get("type").String()))
	name = firstNonEmptyString(
		entry.Get("function.name"),
		entry.Get("name"),
		entry.Get("custom.name"),
	)
	ns = strings.TrimSpace(firstNonEmptyString(
		entry.Get("namespace"),
		entry.Get("function.namespace"),
		entry.Get("custom.namespace"),
	))
	if name == "" && entryType != "" && entryType != "function" && entryType != "custom" && entryType != "tool" {
		if IsOpenAIResponsesHostedToolType(entryType) || IsInteractionsBuiltinToolName(entryType) {
			name = entryType
		}
	}
	return entryType, ns, name
}

func firstExistingResult(values ...gjson.Result) gjson.Result {
	for _, value := range values {
		if value.Exists() && value.Type != gjson.Null {
			return value
		}
	}
	return gjson.Result{}
}

func firstNonEmptyString(values ...gjson.Result) string {
	for _, value := range values {
		if value.Type == gjson.String && strings.TrimSpace(value.String()) != "" {
			return value.String()
		}
	}
	return ""
}

// SetInteractionsToolChoice writes the official string or allowed_tools shape.
func SetInteractionsToolChoice(out []byte, tc InteractionsToolChoice) []byte {
	const path = "generation_config.tool_choice"
	if tc.Mode == "none" || tc.HasWhitelist && len(tc.AllowedTools) == 0 {
		out, _ = sjson.SetBytes(out, path, "none")
	} else if len(tc.AllowedTools) > 0 {
		mode := tc.Mode
		if mode == "" {
			mode = "auto"
		}
		out, _ = sjson.SetBytes(out, path+".allowed_tools.mode", mode)
		out, _ = sjson.SetBytes(out, path+".allowed_tools.tools", tc.AllowedTools)
	} else if tc.Mode != "" {
		out, _ = sjson.SetBytes(out, path, tc.Mode)
	}
	return out
}

// SetInteractionsOpenAIChoice serializes an Interactions selection for Chat
// or Responses. Hosted selectors are valid only for declared hosted tools.
func SetInteractionsOpenAIChoice(out []byte, tc InteractionsToolChoice, chat bool, hosted map[string]bool) []byte {
	mode := "auto"
	if tc.Mode == "any" {
		mode = "required"
	}
	if tc.Mode == "none" || tc.HasWhitelist && len(tc.AllowedTools) == 0 {
		mode = "none"
	}
	if mode == "none" || len(tc.AllowedTools) == 0 {
		out, _ = sjson.SetBytes(out, "tool_choice", mode)
		return out
	}
	var refs [][]byte
	for _, name := range tc.AllowedTools {
		item := []byte(`{"type":"function"}`)
		if chat {
			item, _ = sjson.SetBytes(item, "function.name", name)
		} else if hosted[name] {
			item, _ = sjson.SetBytes(item, "type", name)
		} else {
			item, _ = sjson.SetBytes(item, "name", name)
		}
		refs = append(refs, item)
	}
	if mode == "required" && len(refs) == 1 {
		out, _ = sjson.SetRawBytes(out, "tool_choice", refs[0])
		return out
	}
	choice := []byte(`{"type":"allowed_tools"}`)
	path := ""
	if chat {
		path = "allowed_tools."
	}
	choice, _ = sjson.SetBytes(choice, path+"mode", mode)
	choice = SetRawArrayItems(choice, path+"tools", refs)
	out, _ = sjson.SetRawBytes(out, "tool_choice", choice)
	return out
}

func geminiBuiltinToolKey(name string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "google_search", "web_search", "googlesearch":
		return "googleSearch", true
	case "url_context", "urlcontext":
		return "urlContext", true
	case "code_execution", "codeexecution":
		return "codeExecution", true
	case "google_maps", "googlemaps":
		return "googleMaps", true
	case "file_search", "filesearch":
		return "fileSearch", true
	case "computer_use", "computeruse":
		return "computerUse", true
	case "mcp_server", "mcpserver":
		return "mcpServer", true
	default:
		return "", false
	}
}

// SetInteractionsGeminiToolChoice restricts declared functions for AUTO and
// uses allowedFunctionNames for ANY and VALIDATED. Builtins are filtered on
// the tool list and are never passed as function names.
func SetInteractionsGeminiToolChoice(out []byte, prefix string, choice gjson.Result) []byte {
	tc, ok := ParseInteractionsToolChoice(choice)
	if !ok {
		return out
	}
	mode := strings.ToUpper(tc.Mode)
	toolsPath := prefix + "tools"
	cfg := prefix + "toolConfig.functionCallingConfig."
	tools := gjson.GetBytes(out, toolsPath)
	if tc.HasWhitelist && len(tc.AllowedTools) == 0 {
		out, _ = sjson.DeleteBytes(out, toolsPath)
	}
	var functions []string
	if len(tc.AllowedTools) > 0 {
		declared := make(map[string]bool)
		for _, tool := range tools.Array() {
			for _, fn := range tool.Get("functionDeclarations").Array() {
				declared[fn.Get("name").String()] = true
			}
		}
		builtins := make(map[string]bool)
		allowed := make(map[string]bool)
		for _, name := range tc.AllowedTools {
			if key, builtin := geminiBuiltinToolKey(name); builtin && !declared[name] {
				builtins[key] = true
				continue
			}
			if declared[name] || !tools.IsArray() {
				allowed[name] = true
				functions = append(functions, name)
			}
		}
		var filtered [][]byte
		for _, tool := range tools.Array() {
			if key, ok := geminiBuiltinToolKey(tool.Get("type").String()); ok && builtins[key] {
				filtered = append(filtered, []byte(tool.Raw))
				continue
			}
			var entry []byte
			tool.ForEach(func(k, v gjson.Result) bool {
				if k.Str == "functionDeclarations" && len(functions) > 0 {
					var kept [][]byte
					for _, fn := range v.Array() {
						if mode != "AUTO" || allowed[fn.Get("name").String()] {
							kept = append(kept, []byte(fn.Raw))
						}
					}
					entry = SetRawArrayItems(entry, k.Str, kept)
				} else if key, ok := geminiBuiltinToolKey(k.Str); ok && builtins[key] {
					entry, _ = sjson.SetRawBytes(entry, k.Str, []byte(v.Raw))
				}
				return true
			})
			if len(entry) > 0 {
				filtered = append(filtered, entry)
			}
		}
		if len(filtered) > 0 {
			out = SetRawArrayItems(out, toolsPath, filtered)
		} else {
			out, _ = sjson.DeleteBytes(out, toolsPath)
		}
		if len(functions) == 0 {
			if len(filtered) > 0 {
				return out
			}
			mode = "NONE"
		}
	}
	out, _ = sjson.SetBytes(out, cfg+"mode", mode)
	if len(functions) > 0 && (mode == "ANY" || mode == "VALIDATED") {
		out, _ = sjson.SetBytes(out, cfg+"allowedFunctionNames", functions)
	}
	return out
}

// InteractionsToolName escapes client functions colliding with intrinsic
// Antigravity tools. Escaping each prefix level makes the mapping reversible.
func InteractionsToolName(model, name string, upstream bool) string {
	if !strings.Contains(strings.ToLower(model), "antigravity") {
		return name
	}
	const prefix = "external_"
	base := name
	for strings.HasPrefix(base, prefix) {
		base = strings.TrimPrefix(base, prefix)
	}
	switch base {
	case "read_file", "write_file", "execute_code":
		if upstream {
			return prefix + name
		}
		return strings.TrimPrefix(name, prefix)
	}
	return name
}

// MapInteractionsToolNames keeps declarations, selections and call history
// consistent on both sides of the Interactions request boundary.
func MapInteractionsToolNames(body []byte, model string, upstream bool) []byte {
	if !strings.Contains(strings.ToLower(model), "antigravity") {
		return body
	}
	root := gjson.ParseBytes(body)
	mapName := func(path string, v gjson.Result) {
		if v.Type == gjson.String {
			if mapped := InteractionsToolName(model, v.Str, upstream); mapped != v.Str {
				body, _ = sjson.SetBytes(body, path, mapped)
			}
		}
	}
	for i, tool := range root.Get("tools").Array() {
		prefix := "tools." + strconv.Itoa(i) + "."
		mapName(prefix+"name", tool.Get("name"))
		for _, key := range []string{"function_declarations", "functionDeclarations"} {
			for j, decl := range tool.Get(key).Array() {
				mapName(prefix+key+"."+strconv.Itoa(j)+".name", decl.Get("name"))
			}
		}
	}
	if input := root.Get("input"); input.IsArray() {
		for i, item := range input.Array() {
			switch item.Get("type").String() {
			case "function_call", "function_result":
				mapName("input."+strconv.Itoa(i)+".name", item.Get("name"))
			}
		}
	}
	if tc, ok := ParseInteractionsToolChoice(FindInteractionsToolChoice(root)); ok && tc.HasWhitelist {
		tc = tc.MapAllowedTools(func(name string) string { return InteractionsToolName(model, name, upstream) })
		body, _ = sjson.DeleteBytes(body, "generation_config.tool_choice")
		body = SetInteractionsToolChoice(body, tc)
	}
	return body
}
