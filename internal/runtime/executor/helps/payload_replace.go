package helps

import (
	"encoding/json"
	"slices"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func normalizeSourceProtocol(name string) string {
	switch name = strings.ToLower(strings.TrimSpace(name)); name {
	case "response", "openai-response", "openai-responses":
		return "responses"
	default:
		return name
	}
}

// Evaluate a rule against one read-only view. Collect edits by source byte
// offset to deduplicate overlapping paths and copy the body only once.
func replacePayloadText(body []byte, protocol, root string, rule config.PayloadReplaceRule) []byte {
	steps := rule.Steps()
	if len(steps) == 0 {
		return body
	}
	raw := unsafe.String(unsafe.SliceData(body), len(body))
	source := gjson.Parse(raw)
	if root != "" {
		source = source.Get(root)
	}
	if !source.IsObject() && !source.IsArray() {
		return body
	}
	type edit struct {
		start, end int
		value      []byte
	}
	var edits []edit
	var seen map[int]bool
	if len(rule.Target.Paths) > 0 {
		seen = make(map[int]bool)
	}
	collect := func(text gjson.Result) {
		if text.Type != gjson.String || text.Index <= 0 || text.Index+len(text.Raw) > len(body) || seen[text.Index] {
			return
		}
		// Computed results must not be used as source offsets.
		if unsafe.StringData(text.Raw) != &body[text.Index] {
			return
		}
		if seen != nil {
			seen[text.Index] = true
		}
		updated := text.Str
		for _, step := range steps {
			updated = step.Apply(updated)
		}
		if updated == text.Str {
			return
		}
		value, _ := json.Marshal(updated)
		edits = append(edits, edit{text.Index, text.Index + len(text.Raw), value})
	}
	if seen != nil {
		for _, path := range rule.Target.Paths {
			visitReplacementPath(source, strings.TrimSpace(path), collect)
		}
	} else {
		visitRoleText(source, protocol, rule.Target, collect)
	}
	if len(edits) == 0 {
		return body
	}
	slices.SortFunc(edits, func(a, b edit) int { return a.start - b.start })
	size := len(body)
	for _, e := range edits {
		size += len(e.value) - (e.end - e.start)
	}
	out := make([]byte, 0, size)
	offset := 0
	for _, e := range edits {
		out = append(out, body[offset:e.start]...)
		out = append(out, e.value...)
		offset = e.end
	}
	return append(out, body[offset:]...)
}

func visitRoleText(source gjson.Result, protocol string, target config.PayloadReplaceTarget, visit func(gjson.Result)) {
	var messages, system string
	var responses, gemini, interactions bool
	switch normalizeSourceProtocol(protocol) {
	case "openai":
		messages = "messages"
	case "claude":
		messages, system = "messages", "system"
	case "codex", "responses":
		messages, system, responses = "input", "instructions", true
	case "interactions":
		messages, system, interactions = "input", "system_instruction", true
	case "gemini", "antigravity":
		messages, system, gemini = "contents", "systemInstruction", true
		if !source.Get(system).Exists() {
			system = "system_instruction"
		}
	default:
		return
	}
	collect := func(content gjson.Result) {
		if gemini {
			content = content.Get("parts")
		} else if content.Type == gjson.String {
			visit(content)
			return
		}
		if !content.IsArray() {
			return
		}
		content.ForEach(func(_, part gjson.Result) bool {
			if !part.IsObject() || part.Get("thought").Bool() {
				return true
			}
			if gemini {
				if part.Get("functionCall").Exists() || part.Get("functionResponse").Exists() || part.Get("inlineData").Exists() || part.Get("fileData").Exists() {
					return true
				}
			} else if typ := part.Get("type").Str; typ != "text" && !(responses && typ == "input_text") {
				return true
			}
			visit(part.Get("text"))
			return true
		})
	}
	position, last := 0, 0
	var positions map[int]bool
	if !target.All {
		positions = make(map[int]bool, len(target.Positions))
		for _, index := range target.Positions {
			positions[index] = true
			last = max(last, index)
		}
	}
	selected := func() bool { position++; return target.All || positions[position] }
	if system != "" && target.Role == "system" {
		if field := source.Get(system); field.Exists() && selected() {
			collect(field)
		}
	}
	if !target.All && position >= last {
		return
	}
	array := source.Get(messages)
	if interactions {
		// A string, a Content object or a flat Content array is one user
		// turn. In a Step array, only user_input advances the position.
		if target.Role != "user" {
			return
		}
		if array.IsObject() {
			if array.Get("type").Str == "text" && !array.Get("thought").Bool() && selected() {
				visit(array.Get("text"))
			}
			return
		}
		if array.IsArray() {
			array.ForEach(func(_, item gjson.Result) bool {
				switch item.Get("type").Str {
				case "text":
					if selected() {
						collect(array)
					}
					return false
				case "user_input":
					if selected() {
						collect(item.Get("content"))
					}
				}
				return target.All || position < last
			})
			return
		}
	}
	if (responses || interactions) && array.Type == gjson.String && target.Role == "user" && selected() {
		visit(array)
	}
	if !array.IsArray() {
		return
	}
	array.ForEach(func(_, message gjson.Result) bool {
		if message.Get("role").Str != target.Role {
			return true
		}
		if responses {
			if kind := message.Get("type"); kind.Exists() && kind.Str != "message" {
				return true
			}
		}
		if selected() {
			if gemini {
				collect(message)
			} else {
				collect(message.Get("content"))
			}
		}
		return target.All || position < last
	})
}
