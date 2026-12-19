package interactions

import (
	"strings"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Only promote recognizable media blocks. A business object containing fields
// named "type" and "data" can also carry unrelated structured results.
func geminiFunctionMedia(item gjson.Result) []byte {
	if !item.IsObject() {
		return nil
	}
	field := func(keys ...string) string { return translatorcommon.InteractionsMediaString(item, keys...) }
	kind := field("type")
	var data, filename, mime string
	switch kind {
	case "image", "audio", "document", "video":
		valid := true
		item.ForEach(func(key, _ gjson.Result) bool {
			switch key.String() {
			case "type", "mime_type", "mimeType", "data", "uri", "url", "displayName", "display_name", "sample_rate", "channels", "rate", "resolution", "fps":
			default:
				valid = false
			}
			return valid
		})
		if !valid {
			return nil
		}
		data = field("data")
		if data == "" {
			data = field("uri", "url")
		} else {
			mime = field("mime_type", "mimeType")
		}
	case "input_audio":
		data = field("input_audio.data")
		mime = interactionsInputAudioMimeType(field("input_audio.format"))
	case "image_url":
		data = field("image_url.url", "image_url")
	case "file":
		data, filename = field("file.file_data"), field("file.filename")
	case "":
		if len(item.Map()) != 1 {
			return nil
		}
		data = field("inlineData.data", "inline_data.data")
		mime = field("inlineData.mimeType", "inlineData.mime_type", "inline_data.mime_type", "inline_data.mimeType")
	default:
		return nil
	}
	mime, data, ok := translatorcommon.InteractionsInlineMedia(data, filename, mime)
	if !ok {
		return nil
	}
	part, _ := sjson.SetBytes([]byte(`{"inlineData":{}}`), "inlineData.mimeType", mime)
	part, _ = sjson.SetBytes(part, "inlineData.data", data)
	return part
}

func setGeminiFunctionResult(part []byte, result gjson.Result) []byte {
	if !result.Exists() {
		return part
	}
	var media, other [][]byte
	var texts []string
	for _, item := range result.Array() {
		if inline := geminiFunctionMedia(item); len(inline) > 0 {
			media = append(media, inline)
			continue
		}
		if item.Get("type").String() == "text" && item.Get("text").Type == gjson.String {
			texts = append(texts, item.Get("text").String())
		}
		other = append(other, []byte(item.Raw))
	}
	const response = "functionResponse.response"
	if len(media) > 0 {
		part = translatorcommon.SetRawArrayItems(part, "functionResponse.parts", media)
		switch {
		case len(other) == len(texts):
			part, _ = sjson.SetBytes(part, response+".result", strings.Join(texts, "\n"))
			return part
		case len(other) == 1:
			result = gjson.ParseBytes(other[0])
		default:
			result = gjson.ParseBytes(translatorcommon.JoinRawArray(other))
		}
	}
	path := response
	if !result.IsObject() {
		path += ".result"
	}
	part, _ = sjson.SetRawBytes(part, path, []byte(result.Raw))
	return part
}

func setInteractionsFunctionResult(out []byte, path string, fr gjson.Result) []byte {
	response := fr.Get("response")
	var items [][]byte
	for _, part := range fr.Get("parts").Array() {
		if text := part.Get("text"); text.Exists() && text.String() == "" {
			continue
		}
		if content := geminiPartToInteractionsContent(part); len(content) > 0 {
			items = append(items, content)
		}
	}
	if len(items) == 0 {
		if response.Exists() {
			out, _ = sjson.SetRawBytes(out, path, []byte(response.Raw))
		}
		return out
	}
	if response.IsObject() && len(response.Map()) > 0 {
		text := response.Raw
		if value := response.Get("result"); value.Exists() && len(response.Map()) == 1 {
			text = value.String()
		}
		if strings.TrimSpace(text) != "" {
			block, _ := sjson.SetBytes([]byte(`{"type":"text"}`), "text", text)
			items = append([][]byte{block}, items...)
		}
	}
	return translatorcommon.SetRawArrayItems(out, path, items)
}

// Preserve per-modality counts as subsets of the totals, including explicit
// zeroes. Fall back to the legacy text-only estimate only without a breakdown.
func copyUsageModalities(out []byte, path string, usage gjson.Result, toGemini bool) []byte {
	for _, fields := range [][3]string{
		{"input_tokens_by_modality", "promptTokensDetails", "prompt_tokens_details"},
		{"output_tokens_by_modality", "candidatesTokensDetails", "candidates_tokens_details"},
		{"cached_tokens_by_modality", "cacheTokensDetails", "cache_tokens_details"},
		{"tool_use_tokens_by_modality", "toolUsePromptTokensDetails", "tool_use_prompt_tokens_details"},
	} {
		source := firstNonNullPath(usage, fields[1:])
		dest, countKey := fields[0], "tokens"
		if toGemini {
			source = usage.Get(fields[0])
			dest, countKey = fields[1], "tokenCount"
		}
		if !source.IsArray() {
			continue
		}
		var converted [][]byte
		for _, item := range source.Array() {
			modality := strings.TrimSpace(item.Get("modality").Str)
			count := firstNonNullPath(item, []string{"tokens", "tokenCount", "token_count"})
			if modality == "" || count.Type != gjson.Number || count.Int() < 0 {
				continue
			}
			if toGemini {
				modality = strings.ToUpper(modality)
			} else {
				modality = strings.ToLower(modality)
			}
			block, _ := sjson.SetBytes([]byte(`{}`), "modality", modality)
			block, _ = sjson.SetBytes(block, countKey, count.Int())
			converted = append(converted, block)
		}
		out = translatorcommon.SetRawArrayItems(out, path+"."+dest, converted)
	}
	return out
}
