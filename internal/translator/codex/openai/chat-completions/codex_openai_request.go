// Package openai provides utilities to translate OpenAI Chat Completions
// request JSON into OpenAI Responses API request JSON using gjson/sjson.
// It supports tools, multimodal text/image inputs, and Structured Outputs.
// The package handles the conversion of OpenAI API requests into the format
// expected by the OpenAI Responses API, including proper mapping of messages,
// tools, and generation parameters.
package chat_completions

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"unsafe"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ConvertOpenAIRequestToCodex converts an OpenAI Chat Completions request JSON
// into an OpenAI Responses API request JSON. The transformation follows the
// examples defined in docs/2.md exactly, including tools, multi-turn dialog,
// multimodal text/image handling, and Structured Outputs mapping.
//
// Parameters:
//   - modelName: The name of the model to use for the request
//   - inputRawJSON: The raw JSON request data from the OpenAI Chat Completions API
//   - stream: A boolean indicating if the request is for a streaming response
//
// Returns:
//   - []byte: The transformed request data in OpenAI Responses API format
func ConvertOpenAIRequestToCodex(modelName string, inputRawJSON []byte, stream bool) []byte {
	messages, controls := splitChatHistory(inputRawJSON)
	rawView := unsafe.String(unsafe.SliceData(controls), len(controls))

	out := []byte(`{"instructions":""}`)
	out, _ = sjson.SetBytes(out, "stream", stream)

	for _, key := range []string{"max_completion_tokens", "max_tokens", "max_output_tokens"} {
		if v := gjson.Get(rawView, key); v.Type == gjson.Number {
			out, _ = sjson.SetRawBytes(out, "max_output_tokens", []byte(v.Raw))
			break
		}
	}
	// Map reasoning effort
	if v := gjson.Get(rawView, "reasoning_effort"); v.Exists() {
		out, _ = sjson.SetBytes(out, "reasoning.effort", v.Value())
	} else {
		out, _ = sjson.SetBytes(out, "reasoning.effort", "medium")
	}
	if parallelToolCalls := gjson.Get(rawView, "parallel_tool_calls"); parallelToolCalls.Exists() {
		out, _ = sjson.SetRawBytes(out, "parallel_tool_calls", []byte(parallelToolCalls.Raw))
	} else {
		out, _ = sjson.SetBytes(out, "parallel_tool_calls", true)
	}
	// Summary visibility is applied from the source protocol by the registry.
	out, _ = sjson.SetBytes(out, "include", []string{"reasoning.encrypted_content"})

	// Model
	out, _ = sjson.SetBytes(out, "model", modelName)
	// Client tier selection is governed by the Codex executor's request policy.
	if tier := gjson.Get(rawView, "service_tier"); tier.Exists() {
		out, _ = sjson.SetRawBytes(out, "service_tier", []byte(tier.Raw))
	}

	originalToolNameMap, customToolNames := codexOpenAIToolNames(controls)

	// Keep the input array in its original position in the envelope.
	out, _ = sjson.SetRawBytes(out, "input", []byte(`[]`))

	rf := gjson.Get(rawView, "response_format")
	text := gjson.Get(rawView, "text")
	tools := gjson.Get(rawView, "tools")
	tc := gjson.Get(rawView, "tool_choice")

	// Preserve the original edit order, including when a control fails to
	// encode. Fill short histories early to avoid copying a large schema.
	controlBytes := len(rf.Raw) + len(text.Raw) + len(tools.Raw) + len(tc.Raw)
	envelope := out
	history, itemBytes := buildChatHistory(envelope, messages, controlBytes, originalToolNameMap, customToolNames)
	if itemBytes <= controlBytes {
		out, history = history, nil
	}

	// Map response_format and text settings to Responses API text.format
	if rf.Exists() {
		// Always create text object when response_format provided
		if !gjson.GetBytes(out, "text").Exists() {
			out, _ = sjson.SetRawBytes(out, "text", []byte(`{}`))
		}

		rft := rf.Get("type").String()
		switch rft {
		case "text":
			out, _ = sjson.SetBytes(out, "text.format.type", "text")
		case "json_schema":
			js := rf.Get("json_schema")
			if js.Exists() {
				out, _ = sjson.SetBytes(out, "text.format.type", "json_schema")
				if v := js.Get("name"); v.Exists() {
					out, _ = sjson.SetBytes(out, "text.format.name", v.Value())
				}
				if v := js.Get("strict"); v.Exists() {
					out, _ = sjson.SetBytes(out, "text.format.strict", v.Value())
				}
				if v := js.Get("schema"); v.Exists() {
					out, _ = sjson.SetRawBytes(out, "text.format.schema", normalizeCodexResponseFormatSchema([]byte(v.Raw)))
				}
			}
		}
	}
	// Chat's top-level verbosity takes precedence over the legacy nested form.
	verbosity := gjson.Get(rawView, "verbosity")
	if !verbosity.Exists() {
		verbosity = text.Get("verbosity")
	}
	if verbosity.Exists() {
		out, _ = sjson.SetRawBytes(out, "text.verbosity", []byte(verbosity.Raw))
	}

	// Map tools (flatten function fields)
	if arr := tools.Array(); tools.IsArray() && len(arr) > 0 {
		out, _ = sjson.SetRawBytes(out, "tools", []byte(`[]`))
		for _, t := range arr {
			toolType := t.Get("type").String()
			if toolType == "custom" {
				definition := codexOpenAICustomToolDefinition(t)
				item, _ := sjson.SetBytes([]byte(definition.Raw), "type", "custom")
				name := definition.Get("name").String()
				if short, ok := originalToolNameMap[name]; ok {
					name = short
				} else {
					name = shortenNameIfNeeded(name)
				}
				item, _ = sjson.SetBytes(item, "name", name)
				out, _ = sjson.SetRawBytes(out, "tools.-1", item)
				continue
			}
			// Pass through built-in tools (e.g. {"type":"web_search"}) directly for the Responses API.
			// Function definitions still need flattening; custom declarations were handled above.
			if toolType != "" && toolType != "function" && t.IsObject() {
				out, _ = sjson.SetRawBytes(out, "tools.-1", []byte(t.Raw))
				continue
			}

			if toolType == "function" {
				item := []byte(`{}`)
				item, _ = sjson.SetBytes(item, "type", "function")
				fn := t.Get("function")
				if fn.Exists() {
					if v := fn.Get("name"); v.Exists() {
						name := v.String()
						if short, ok := originalToolNameMap[name]; ok {
							name = short
						} else {
							name = shortenNameIfNeeded(name)
						}
						item, _ = sjson.SetBytes(item, "name", name)
					}
					if v := fn.Get("description"); v.Exists() {
						item, _ = sjson.SetBytes(item, "description", v.Value())
					}
					if v := fn.Get("parameters"); v.Exists() {
						item, _ = sjson.SetRawBytes(item, "parameters", []byte(v.Raw))
					}
					if v := fn.Get("strict"); v.Exists() {
						item, _ = sjson.SetBytes(item, "strict", v.Value())
					}
				}
				out, _ = sjson.SetRawBytes(out, "tools.-1", item)
			}
		}
	}

	// Map tool_choice when present.
	// Chat Completions: "tool_choice" can be a string ("auto"/"none") or an object (e.g. {"type":"function","function":{"name":"..."}}).
	// Responses API: keep built-in tool choices as-is; flatten function choice to {"type":"function","name":"..."}.
	if tc.Exists() {
		switch {
		case tc.Type == gjson.String:
			out, _ = sjson.SetBytes(out, "tool_choice", tc.String())
		case tc.IsObject():
			tcType := tc.Get("type").String()
			if tcType == "function" || tcType == "custom" {
				name := tc.Get("function.name").String()
				if tcType == "custom" {
					name = tc.Get("name").String()
					if name == "" {
						name = tc.Get("custom.name").String()
					}
				} else if customToolNames[name] {
					tcType = "custom"
				}
				if name != "" {
					if short, ok := originalToolNameMap[name]; ok {
						name = short
					} else {
						name = shortenNameIfNeeded(name)
					}
				}
				choice := []byte(`{}`)
				choice, _ = sjson.SetBytes(choice, "type", tcType)
				if name != "" {
					choice, _ = sjson.SetBytes(choice, "name", name)
				}
				out, _ = sjson.SetRawBytes(out, "tool_choice", choice)
			} else if tcType != "" {
				// Built-in tool choices (e.g. {"type":"web_search"}) are already Responses-compatible.
				out, _ = sjson.SetRawBytes(out, "tool_choice", []byte(tc.Raw))
			}
		}
	}

	out, _ = sjson.SetBytes(out, "store", false)
	if history == nil {
		return out
	}
	// The envelope ends in "input":[]}. Control edits append fields before
	// its closing brace. Append only those fields to the populated envelope.
	prefix := envelope[:len(envelope)-1]
	if bytes.HasPrefix(out, prefix) {
		return append(history[:len(history)-1], out[len(prefix):]...)
	}
	// An unencodable control can reset the document. Preserve the legacy
	// deferred array insertion even when the original slot no longer exists.
	input := history[len(envelope)-len(`[]}`) : len(history)-1]
	out, _ = sjson.SetRawBytes(out, "input", input)
	return out
}

// splitChatHistory borrows the original messages for this call only.
// Keep the array brackets and all other fields in order so repeated control
// lookups skip large histories without changing duplicate-key resolution.
func splitChatHistory(raw []byte) (gjson.Result, []byte) {
	messages := gjson.Get(unsafe.String(unsafe.SliceData(raw), len(raw)), "messages")
	if !messages.IsArray() || len(messages.Raw) < 1024 ||
		len(messages.Raw) <= len(raw)/2 || !strings.HasSuffix(messages.Raw, "]") {
		return messages, raw
	}
	start, end := messages.Index+1, messages.Index+len(messages.Raw)-1
	controls := make([]byte, 0, len(raw)-(end-start))
	controls = append(controls, raw[:start]...)
	return messages, append(controls, raw[end:]...)
}

// buildChatHistory writes directly into an independent envelope and returns
// the sum of the encoded item lengths, excluding array separators.
func buildChatHistory(controls []byte, messages gjson.Result, controlBytes int, originalToolNameMap map[string]string, customToolNames map[string]bool) ([]byte, int) {
	if !messages.IsArray() || !bytes.HasSuffix(controls, []byte(`"input":[]}`)) {
		return controls, 0
	}
	arr := messages.Array()
	if len(arr) == 0 {
		return controls, 0
	}
	// Allow room for a message wrapper and text part per turn. Defer
	// large reservations until we actually emit some content.
	dst := chatInputWriter{hint: len(controls) + len(messages.Raw) + 64*len(arr) + min(controlBytes, len(messages.Raw))}
	dst.Grow(min(dst.hint, 512))
	dst.Write(controls[:len(controls)-len(`]}`)])
	var toolBatch codexOpenAIToolBatch
	for i, m := range arr {
		role := m.Get("role").String()
		if role == "tool" {
			// Explicit results can refer to an earlier assistant turn.
			toolCallID, custom, matched := toolBatch.consume(m.Get("tool_call_id").String())
			if !matched {
				continue
			}
			dst.items++
			dst.separator()
			if custom {
				dst.WriteString(`{"type":"custom_tool_call_output","call_id":`)
			} else {
				dst.WriteString(`{"type":"function_call_output","call_id":`)
			}
			dst.quoted(toolCallID)
			dst.WriteString(`,"output":`)
			dst.writeToolOutput(m.Get("content"))
			dst.WriteByte('}')
			continue
		}

		toolBatch.end()
		dst.writeMessage(role, m.Get("content"))
		if role != "assistant" {
			continue
		}
		calls := m.Get("tool_calls")
		if !calls.IsArray() {
			continue
		}
		toolCalls := calls.Array()
		toolBatch.begin(toolCalls, arr)
		for j, tc := range toolCalls {
			name, input, custom, valid := codexOpenAIReplayToolCall(tc, customToolNames)
			if !valid {
				continue
			}
			callID, accepted := toolBatch.add(tc.Get("id").String(), custom, i, j)
			if !accepted {
				continue
			}
			if short, ok := originalToolNameMap[name]; ok {
				name = short
			} else {
				name = shortenNameIfNeeded(name)
			}
			if custom && name == "apply_patch" && tc.Get("type").Str == "function" {
				input = translatorcommon.UnwrapApplyPatchHistory(input)
			} else if !custom && strings.TrimSpace(input) == "" {
				input = "{}"
			}
			dst.writeCall(callID, name, input, custom)
		}
	}
	if dst.items == 0 {
		return controls, 0
	}
	dst.WriteString("]}")
	itemBytes := dst.Len() - len(controls) - (dst.items - 1)
	// Filtered attachments can dwarf the retained history.
	if dst.Cap() > 64<<10 && dst.Len() < dst.Cap()/2 {
		return bytes.Clone(dst.Bytes()), itemBytes
	}
	return dst.Bytes(), itemBytes
}

type chatInputWriter struct {
	bytes.Buffer
	hint  int
	items int
}

// Match sjson's string encoding, including its treatment of ASCII HTML
// characters. Encoding directly into the buffer avoids a marshaled copy.
func (dst *chatInputWriter) quoted(value string) {
	// Histories can include large ignored fields. Wait until emitted data
	// accounts for a fraction of the estimate before reserving it all.
	if dst.hint > dst.Cap() && dst.Len()+len(value) >= dst.hint/32 {
		dst.Grow(dst.hint - dst.Len())
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c < ' ' || c > 0x7f || c == '"' || c == '\\' {
			_ = json.NewEncoder(&dst.Buffer).Encode(value)
			dst.Truncate(dst.Len() - 1) // Remove the encoder's trailing newline.
			return
		}
	}
	dst.WriteByte('"')
	dst.WriteString(value)
	dst.WriteByte('"')
}

func (dst *chatInputWriter) optionalString(key, value string) {
	if value != "" {
		dst.WriteByte(',')
		dst.quoted(key)
		dst.WriteByte(':')
		dst.quoted(value)
	}
}

func (dst *chatInputWriter) writeCall(callID, name, input string, custom bool) {
	dst.items++
	dst.separator()
	if custom {
		dst.WriteString(`{"type":"custom_tool_call","call_id":`)
	} else {
		dst.WriteString(`{"type":"function_call","call_id":`)
	}
	dst.quoted(callID)
	dst.WriteString(`,"name":`)
	dst.quoted(name)
	if custom {
		dst.WriteString(`,"input":`)
	} else {
		dst.WriteString(`,"arguments":`)
	}
	dst.quoted(input)
	dst.WriteByte('}')
}

func (dst *chatInputWriter) writeMessage(role string, content gjson.Result) {
	start := dst.Len()
	dst.separator()
	dst.WriteString(`{"type":"message","role":`)
	if role == "system" {
		role = "developer"
	}
	dst.quoted(role)
	dst.WriteString(`,"content":[`)
	parts := dst.Len()
	if content.Type == gjson.String && content.Str != "" {
		dst.writeText(role, content.Str)
	} else if content.IsArray() {
		for _, part := range content.Array() {
			switch part.Get("type").String() {
			case "text":
				dst.writeText(role, part.Get("text").String())
			case "image_url":
				if role != "user" {
					continue
				}
				dst.separator()
				dst.WriteString(`{"type":"input_image"`)
				if u := part.Get("image_url.url"); u.Exists() {
					dst.WriteString(`,"image_url":`)
					dst.quoted(u.String())
				}
				if detail := part.Get("image_url.detail"); detail.Exists() {
					dst.WriteString(`,"detail":`)
					dst.WriteString(detail.Raw)
				}
				dst.WriteByte('}')
			case "input_audio":
				// The selected executor knows which audio shape the target accepts.
				if role == "user" {
					dst.separator()
					dst.WriteString(part.Raw)
				}
			case "file":
				if role != "user" {
					continue
				}
				data := part.Get("file.file_data").String()
				if data == "" {
					continue
				}
				dst.separator()
				dst.WriteString(`{"type":"input_file","file_data":`)
				dst.quoted(data)
				dst.optionalString("filename", part.Get("file.filename").String())
				dst.WriteByte('}')
			}
		}
	}
	// Tool-only assistant turns must not emit an empty message.
	if role == "assistant" && dst.Len() == parts {
		dst.Truncate(start)
		return
	}
	dst.items++
	dst.WriteString("]}")
}

func (dst *chatInputWriter) writeText(role, text string) {
	dst.separator()
	if role == "assistant" {
		dst.WriteString(`{"type":"output_text","text":`)
	} else {
		dst.WriteString(`{"type":"input_text","text":`)
	}
	dst.quoted(text)
	dst.WriteByte('}')
}

// Items in both input and content are always objects.
func (dst *chatInputWriter) separator() {
	if dst.Len() > 0 && dst.Bytes()[dst.Len()-1] != '[' {
		dst.WriteByte(',')
	}
}

// shortenNameIfNeeded applies the simple shortening rule for a single name.
// If the name length exceeds 64, it will try to preserve the "mcp__" prefix and last segment.
// Otherwise it truncates to 64 characters.
func shortenNameIfNeeded(name string) string {
	const limit = 64
	if len(name) <= limit {
		return name
	}
	if strings.HasPrefix(name, "mcp__") {
		// Keep prefix and last segment after '__'
		idx := strings.LastIndex(name, "__")
		if idx > 0 {
			candidate := "mcp__" + name[idx+2:]
			if len(candidate) > limit {
				return candidate[:limit]
			}
			return candidate
		}
	}
	return name[:limit]
}

// buildShortNameMap generates unique short names (<=64) for the given list of names.
// It preserves the "mcp__" prefix with the last segment when possible and ensures uniqueness
// by appending suffixes like "~1", "~2" if needed.
func buildShortNameMap(names []string) map[string]string {
	const limit = 64
	used := map[string]struct{}{}
	m := map[string]string{}

	baseCandidate := func(n string) string {
		if len(n) <= limit {
			return n
		}
		if strings.HasPrefix(n, "mcp__") {
			idx := strings.LastIndex(n, "__")
			if idx > 0 {
				cand := "mcp__" + n[idx+2:]
				if len(cand) > limit {
					cand = cand[:limit]
				}
				return cand
			}
		}
		return n[:limit]
	}

	makeUnique := func(cand string) string {
		if _, ok := used[cand]; !ok {
			return cand
		}
		base := cand
		for i := 1; ; i++ {
			suffix := "_" + strconv.Itoa(i)
			allowed := limit - len(suffix)
			if allowed < 0 {
				allowed = 0
			}
			tmp := base
			if len(tmp) > allowed {
				tmp = tmp[:allowed]
			}
			tmp = tmp + suffix
			if _, ok := used[tmp]; !ok {
				return tmp
			}
		}
	}

	for _, n := range names {
		cand := baseCandidate(n)
		uniq := makeUnique(cand)
		used[uniq] = struct{}{}
		m[n] = uniq
	}
	return m
}
