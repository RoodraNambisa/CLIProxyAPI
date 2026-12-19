package responses

import (
	"strings"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func responsesToolOutputHasContentParts(arr gjson.Result) bool {
	found := false
	arr.ForEach(func(_, part gjson.Result) bool {
		if !part.IsObject() {
			return true
		}
		switch part.Get("type").String() {
		case "input_text", "output_text", "input_image", "input_file", "input_audio":
			found = true
			return false
		}
		return true
	})
	return found
}

func responsesToolOutputTextBlock(text string) []byte {
	out, _ := sjson.SetBytes([]byte(`{"type":"text"}`), "text", text)
	return out
}

func responsesToolOutputMedia(part gjson.Result, kind string) []byte {
	field := func(paths ...string) string { return translatorcommon.InteractionsMediaString(part, paths...) }
	var uri, data, mime, filename string
	switch kind {
	case "image":
		uri = field("image_url", "image_url.url", "url")
	case "document":
		filename = field("filename")
		data = field("file_data")
		uri = field("file_url")
	case "audio":
		uri = field("audio_url")
		if uri == "" {
			data = field("input_audio.data")
			if format := field("input_audio.format"); format != "" {
				mime = responsesInputAudioMIMEType(format)
			}
		}
	}
	out, _ := sjson.SetBytes([]byte(`{}`), "type", kind)
	if data == "" && uri != "" {
		if !strings.HasPrefix(strings.ToLower(uri), "data:") {
			if kind == "audio" {
				return nil
			}
			out, _ = sjson.SetBytes(out, "uri", uri)
			return out
		}
		data = uri
	}
	if data == "" {
		return nil
	}
	if kind != "audio" || uri != "" || strings.HasPrefix(strings.ToLower(data), "data:") {
		var ok bool
		mime, data, ok = translatorcommon.InteractionsInlineMedia(data, filename, mime)
		if !ok {
			return nil
		}
	}
	if kind == "audio" {
		if typ := field("format.type"); typ != "" {
			mime = typ
		}
		switch strings.ToLower(mime) {
		case "audio/pcm", "pcm16":
			mime = "audio/l16"
			out, _ = sjson.SetBytes(out, "channels", 1)
		case "audio/mp4":
			mime = "audio/m4a"
		}
		if rate := part.Get("format.sample_rate"); rate.Type == gjson.Number && rate.Int() > 0 {
			out, _ = sjson.SetBytes(out, "sample_rate", rate.Int())
		}
	}
	if mime != "" {
		out, _ = sjson.SetBytes(out, "mime_type", mime)
	}
	out, _ = sjson.SetBytes(out, "data", data)
	return out
}

func responsesToolOutputArrayToInteractions(arr gjson.Result) [][]byte {
	var items [][]byte
	arr.ForEach(func(_, part gjson.Result) bool {
		kind := part.Get("type").String()
		var item []byte
		switch kind {
		case "input_text", "output_text":
			item = responsesToolOutputTextBlock(part.Get("text").String())
		case "input_image", "input_file", "input_audio":
			media := strings.TrimPrefix(kind, "input_")
			if media == "file" {
				media = "document"
			}
			item = responsesToolOutputMedia(part, media)
			if len(item) == 0 {
				note := "[unconvertible " + kind + "]"
				if id := translatorcommon.InteractionsMediaString(part, "file_id"); id != "" {
					note = "[" + kind + ": file_id=" + id + "]"
				}
				item = responsesToolOutputTextBlock(note)
			}
		case "text":
			if part.Get("text").Type == gjson.String {
				item = []byte(part.Raw)
			}
		case "image", "document", "audio", "video":
			if translatorcommon.InteractionsMediaString(part, "data", "uri") != "" {
				item = []byte(part.Raw)
			}
		}
		if len(item) == 0 {
			item = responsesToolOutputTextBlock(jsonStringValue(part, ""))
		}
		items = append(items, item)
		return true
	})
	return items
}

// Keep ordinary JSON tool results opaque. Only convert content arrays with
// recognizable media so image and audio data never becomes a text transcript.
func interactionsToolOutputToResponses(result gjson.Result) [][]byte {
	if !result.IsArray() {
		return nil
	}
	var items [][]byte
	hasMedia := false
	for _, part := range result.Array() {
		kind := part.Get("type").String()
		if kind == "text" && part.Get("text").Type == gjson.String {
			block, _ := sjson.SetBytes([]byte(`{"type":"input_text"}`), "text", part.Get("text").String())
			items = append(items, block)
			continue
		}
		uri := translatorcommon.InteractionsMediaString(part, "uri", "url")
		data := translatorcommon.InteractionsMediaString(part, "data")
		mime := translatorcommon.InteractionsMediaString(part, "mime_type", "mimeType")
		if uri == "" && data != "" && mime != "" {
			uri = "data:" + mime + ";base64," + data
		}
		if uri == "" {
			return nil
		}
		var block []byte
		switch kind {
		case "image":
			block, _ = sjson.SetBytes([]byte(`{"type":"input_image"}`), "image_url", uri)
		case "audio":
			block, _ = sjson.SetBytes([]byte(`{"type":"input_audio"}`), "audio_url", uri)
			if mime == "audio/l16" {
				block, _ = sjson.SetBytes(block, "format.type", "audio/pcm")
			}
			if rate := part.Get("sample_rate").Int(); rate > 0 {
				block, _ = sjson.SetBytes(block, "format.sample_rate", rate)
			}
		case "document", "video":
			key := "file_url"
			if data != "" {
				key = "file_data"
			}
			block, _ = sjson.SetBytes([]byte(`{"type":"input_file"}`), key, uri)
		default:
			return nil
		}
		hasMedia = true
		items = append(items, block)
	}
	if !hasMedia {
		return nil
	}
	return items
}

func responsesInputAudioMIMEType(format string) string {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "wav":
		return "audio/wav"
	case "flac":
		return "audio/flac"
	case "opus":
		return "audio/opus"
	case "pcm16":
		return "audio/pcm"
	default:
		return "audio/mpeg"
	}
}
