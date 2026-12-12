package helps

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	codexgemini "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/gemini"
	"github.com/tidwall/gjson"
)

// Copilot uses the Responses message shapes and the stream mode requested by
// the caller. Its selected model supplies defaults for omitted reasoning.
func convertCopilotGeminiRequestToResponses(model string, body []byte, stream bool) ([]byte, error) {
	source, err := normalizeCopilotGeminiCallIDs(body)
	if err != nil {
		return nil, err
	}
	wire := codexgemini.ConvertGeminiRequestToCodex(model, source, stream)
	doc := jsondoc.NewDoc(wire)
	_ = doc.Set("stream", stream)
	_ = doc.Delete("store")
	_ = doc.Delete("include")
	_ = doc.Delete("parallel_tool_calls")
	if doc.Get("service_tier").String() == "ultrafast" {
		_ = doc.Delete("service_tier")
	}
	if doc.Get("reasoning.effort").String() == "medium" && !copilotGeminiHasExplicitEffort(body) {
		_ = doc.Delete("reasoning")
	}
	return doc.Bytes(), nil
}

func copilotGeminiHasExplicitEffort(body []byte) bool {
	generation := gjson.GetBytes(body, "generationConfig")
	if !generation.Exists() {
		generation = gjson.GetBytes(body, "generation_config")
	}
	config := generation.Get("thinkingConfig")
	if !config.IsObject() {
		config = generation.Get("thinking_config")
	}
	for _, obj := range []gjson.Result{generation, config} {
		for _, field := range []string{"thinkingLevel", "thinking_level"} {
			if v := obj.Get(field); v.Type == gjson.String && strings.TrimSpace(v.String()) != "" {
				return true
			}
		}
	}
	for _, field := range []string{"thinkingBudget", "thinking_budget"} {
		if v := config.Get(field); v.Type == gjson.Number {
			_, valid := thinking.ConvertBudgetToLevel(int(v.Int()))
			return valid
		}
	}
	return false
}

// The second result distinguishes the client-side callId alias from the
// canonical IDs accepted by the Codex translator.
func copilotGeminiToolID(node gjson.Result) (string, bool) {
	for _, key := range []string{"id", "call_id", "callId"} {
		if id := strings.TrimSpace(node.Get(key).String()); id != "" {
			return id, key == "callId"
		}
	}
	return "", false
}

func normalizeCopilotGeminiCallIDs(body []byte) ([]byte, error) {
	if !bytes.Contains(body, []byte(`"function`)) && !bytes.Contains(body, []byte(`\u`)) {
		return body, nil
	}
	type call struct{ id, name string }
	var pending []call
	var doc *jsondoc.Doc
	var generated int
	var previousRole string
	for i, content := range gjson.GetBytes(body, "contents").Array() {
		parts := content.Get("parts")
		role := copilotNormalizeGeminiTurnRole(content.Get("role").String(), parts, previousRole)
		if (role == "assistant" && previousRole != role) || (role == "user" && !copilotGeminiPartsHaveFunctionResponse(parts)) {
			pending = pending[:0]
		}
		previousRole = role
		for j, part := range parts.Array() {
			if copilotIsGeminiThoughtPart(part) || part.Get("text").Exists() {
				continue
			}
			var key string
			var node gjson.Result
			for _, field := range []string{"functionCall", "function_call", "functionResponse", "function_response"} {
				if v := part.Get(field); v.Exists() {
					key, node = field, v
					break
				}
			}
			if key == "" {
				continue
			}
			// The converter emits the media instead if the same part also carries a tool.
			inline := part.Get("inlineData")
			if !inline.Exists() {
				inline = part.Get("inline_data")
			}
			if inline.Get("data").String() != "" && (inline.Get("mimeType").String() != "" || inline.Get("mime_type").String() != "") {
				continue
			}
			file := part.Get("fileData")
			if !file.Exists() {
				file = part.Get("file_data")
			}
			if file.Get("fileUri").String() != "" || file.Get("file_uri").String() != "" {
				continue
			}
			id, alias := copilotGeminiToolID(node)
			writeID := alias
			name := node.Get("name").String()
			switch {
			case key == "functionCall" || key == "function_call":
				if id == "" {
					// Match the ID the native converter gives this anonymous call.
					generated++
					id = fmt.Sprintf("call_gemini_%016d", generated)
				}
				pending = append(pending, call{id, name})
			case len(pending) == 0:
				if id == "" {
					return nil, fmt.Errorf("cannot match Gemini functionResponse %q without a pending call. Resend matching call IDs", name)
				}
			default:
				match := slices.IndexFunc(pending, func(c call) bool { return c.id == id })
				if id == "" || (alias && match < 0) {
					sameName := func(c call) bool { return c.name == name }
					match = slices.IndexFunc(pending, sameName)
					// Name-only results consume same-name calls in issue order.
					// A conflicting explicit alias needs an unambiguous match.
					if name == "" || match < 0 || (alias && slices.ContainsFunc(pending[match+1:], sameName)) {
						return nil, fmt.Errorf("cannot match Gemini functionResponse %q to a unique pending call. Resend matching call IDs", name)
					}
					id = pending[match].id
					writeID = true
				}
				if match >= 0 {
					pending = slices.Delete(pending, match, match+1)
				}
			}
			if key == "function_call" || key == "function_response" {
				if doc == nil {
					doc = jsondoc.NewDoc(body)
				}
				path := fmt.Sprintf("contents.%d.parts.%d.", i, j)
				_ = doc.Delete(path + key)
				if key == "function_call" {
					key = "functionCall"
				} else {
					key = "functionResponse"
				}
				_ = doc.SetRaw(path+key, node.Raw)
				writeID = true
			}
			if writeID {
				if doc == nil {
					doc = jsondoc.NewDoc(body)
				}
				if err := doc.Set(fmt.Sprintf("contents.%d.parts.%d.%s.id", i, j, key), id); err != nil {
					return nil, err
				}
			}
		}
	}
	if doc == nil {
		return body, nil
	}
	return doc.Bytes(), nil
}
