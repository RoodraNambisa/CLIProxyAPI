package helps

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	openairesponses "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/openai/openai/responses"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const openAIToolResultImageOmittedText = "[image omitted: unsupported by upstream]"

func OpenAIToolResultPolicyFromRequest(req core.Request) (textOnly, bound bool) {
	modalities, bound := coreauth.ResolvedModelInputModalities(req)
	return len(modalities) == 1 && modalities[0] == "text", bound
}

// ShouldNormalizeOpenAIToolResultsForModel supports direct executor callers
// without a Manager binding. A selected upstream name wins over an alias pool;
// an ambiguous pool opts in only when every matching model is text-only.
func ShouldNormalizeOpenAIToolResultsForModel(compat *config.OpenAICompatibility, upstreamModel, requestedModel string) bool {
	if compat == nil || compat.Disabled {
		return false
	}
	textOnly := func(model config.OpenAICompatibilityModel) bool {
		modalities := model.GetInputModalities()
		return len(modalities) == 1 && modalities[0] == "text"
	}
	for _, exact := range []bool{true, false} {
		for _, model := range compat.Models {
			name, selected := strings.TrimSpace(model.Name), strings.TrimSpace(upstreamModel)
			matches := selected != "" && strings.EqualFold(name, selected)
			if !exact {
				parsed := thinking.ParseSuffix(name)
				matches = selected != "" && !parsed.HasSuffix && strings.EqualFold(parsed.ModelName, thinking.ParseSuffix(selected).ModelName)
			}
			if matches {
				return textOnly(model)
			}
		}
	}
	requested := strings.TrimSpace(thinking.ParseSuffix(requestedModel).ModelName)
	matched := false
	for _, model := range compat.Models {
		if requested == "" || !strings.EqualFold(requested, strings.TrimSpace(thinking.ParseSuffix(model.Alias).ModelName)) {
			continue
		}
		matched = true
		if !textOnly(model) {
			return false
		}
	}
	return matched
}

// NormalizeOpenAIToolResultsTextOnly flattens tool content and removes images
// relayed to the user message immediately following a batch of tool results.
// Business JSON and stringified JSON stay opaque, and the original request is
// never mutated because a retry may select a model that accepts tool images.
func NormalizeOpenAIToolResultsTextOnly(payload []byte) []byte {
	return normalizeToolContentArray(payload, "messages", "content", func(item gjson.Result) bool {
		return item.Get("role").String() == "tool"
	})
}

// NormalizeResponsesToolResultsTextOnly covers the native compact request body.
func NormalizeResponsesToolResultsTextOnly(payload []byte) []byte {
	return normalizeToolContentArray(payload, "input", "output", func(item gjson.Result) bool {
		switch item.Get("type").String() {
		case "function_call_output", "custom_tool_call_output":
			return true
		}
		return false
	})
}

func normalizeToolContentArray(payload []byte, arrayPath, contentField string, eligible func(gjson.Result) bool) []byte {
	itemsValue := gjson.GetBytes(payload, arrayPath)
	if !itemsValue.IsArray() || !gjson.ValidBytes(payload) {
		return payload
	}
	var items [][]byte
	batchStart := 0
	changed := false
	itemsValue.ForEach(func(_, item gjson.Result) bool {
		raw := []byte(item.Raw)
		if eligible(item) {
			content := item.Get(contentField)
			if content.Exists() && content.Type != gjson.String {
				if updated, err := sjson.SetBytes(raw, contentField, flattenOpenAIToolResultContent(content)); err == nil {
					raw, changed = updated, true
				}
			}
			items = append(items, raw)
			return true
		}
		if arrayPath == "messages" && batchStart < len(items) && item.Get("role").Str == "user" {
			if updated, stripped := stripOpenAIToolRelay(item, items[batchStart:]); stripped {
				raw, changed = updated, true
			}
		}
		if raw != nil {
			items = append(items, raw)
		}
		batchStart = len(items)
		return true
	})
	if !changed {
		return payload
	}
	if updated, err := sjson.SetRawBytes(payload, arrayPath, common.JoinRawArray(items)); err == nil {
		return updated
	}
	return payload
}

func flattenOpenAIToolResultContent(content gjson.Result) string {
	if !content.IsArray() {
		return openAIToolResultPartText(content)
	}
	var parts []string
	content.ForEach(func(_, item gjson.Result) bool {
		parts = append(parts, openAIToolResultPartText(item))
		return true
	})
	return strings.Join(parts, "\n\n")
}

func openAIToolResultPartText(part gjson.Result) string {
	if part.Type == gjson.String {
		return part.Str
	}
	if part.IsObject() {
		switch strings.ToLower(strings.TrimSpace(part.Get("type").String())) {
		case "image", "image_url", "input_image":
			return openAIToolResultImageOmittedText
		case "text", "input_text", "output_text":
			if text := part.Get("text"); text.Type == gjson.String {
				return text.Str
			}
		}
	}
	return part.Raw
}

// Consume only the generated relay prefix. A subsequent user prompt can itself
// look like an attribution label or be followed by the user's own attachments.
func stripOpenAIToolRelay(user gjson.Result, tools [][]byte) ([]byte, bool) {
	content := user.Get("content")
	if !content.IsArray() {
		return nil, false
	}
	parts := content.Array()
	if len(parts) < 2 || parts[0].Get("type").Str != "text" {
		return nil, false
	}
	notice := parts[0].Get("text").Str
	allowFiles := notice == openairesponses.ToolResultMediaRelayNotice
	if !allowFiles && notice != openairesponses.ToolResultImageRelayNotice {
		return nil, false
	}

	byID := make(map[string][]int)
	var placeholders []int
	for idx, tool := range tools {
		id := gjson.GetBytes(tool, "tool_call_id").Str
		byID[id] = append(byID[id], idx)
		switch gjson.GetBytes(tool, "content").Str {
		case openairesponses.ToolResultImagePlaceholder, openairesponses.ToolResultMediaPlaceholder:
			placeholders = append(placeholders, idx)
		}
	}
	var files [][]byte
	omit := make(map[int]bool)
	i := 1
	for i < len(parts) {
		start := i
		var attributed []int
		if len(tools) > 1 && parts[i].Get("type").Str == "text" {
			label, prefix := strings.CutPrefix(parts[i].Get("text").Str, openairesponses.ToolResultAttributionPrefix)
			id, suffix := strings.CutSuffix(label, ":")
			if !prefix || !suffix || id == "" || len(byID[id]) == 0 {
				break
			}
			attributed = byID[id]
			i++
		}
		first := i
		firstFile := len(files)
		hasImage := false
		for i < len(parts) {
			kind := parts[i].Get("type").Str
			if kind == "image_url" || kind == "input_image" || kind == "image" {
				hasImage = true
			} else if allowFiles && kind == "file" {
				if len(files) == firstFile && first > start {
					files = append(files, []byte(parts[start].Raw))
				}
				files = append(files, []byte(parts[i].Raw))
			} else {
				break
			}
			i++
		}
		if i == first {
			i = start
			break
		}
		if hasImage {
			indices := attributed
			if len(indices) == 0 {
				indices = placeholders
			}
			if len(indices) == 0 {
				indices = []int{len(tools) - 1}
			}
			for _, index := range indices {
				omit[index] = true
			}
		}
		if len(attributed) == 0 {
			break
		}
	}
	if len(omit) == 0 {
		return nil, false
	}
	var kept [][]byte
	if len(files) > 0 {
		documents, _ := sjson.SetBytes([]byte(`{"type":"text"}`), "text", openairesponses.ToolResultDocumentRelayNotice)
		kept = append(kept, documents)
		kept = append(kept, files...)
	}
	for _, part := range parts[i:] {
		kept = append(kept, []byte(part.Raw))
	}
	var updated []byte
	if len(kept) > 0 {
		var err error
		updated, err = sjson.SetRawBytes([]byte(user.Raw), "content", common.JoinRawArray(kept))
		if err != nil {
			return nil, false
		}
	}
	for index := range omit {
		tool := tools[index]
		text := gjson.GetBytes(tool, "content").Str
		if strings.Contains(text, openAIToolResultImageOmittedText) {
			continue
		}
		switch text {
		case "", openairesponses.ToolResultImagePlaceholder:
			text = openAIToolResultImageOmittedText
		case openairesponses.ToolResultMediaPlaceholder:
			text = openairesponses.ToolResultDocumentPlaceholder + "\n\n" + openAIToolResultImageOmittedText
		default:
			text += "\n\n" + openAIToolResultImageOmittedText
		}
		if marked, err := sjson.SetBytes(tool, "content", text); err == nil {
			tools[index] = marked
		}
	}
	return updated, true
}
