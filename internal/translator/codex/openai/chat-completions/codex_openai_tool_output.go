package chat_completions

import "github.com/tidwall/gjson"

func (dst *chatInputWriter) writeToolOutput(content gjson.Result) {
	if content.Type == gjson.String {
		text := content.String()
		// Decode only complete image-content arrays, never arbitrary business JSON.
		if gjson.Valid(text) {
			structured := gjson.Parse(text)
			if structured.IsArray() {
				for _, item := range structured.Array() {
					if url, fileID, _ := codexOpenAIToolImageFields(item); url != "" || fileID != "" {
						content = structured
						break
					}
				}
			}
		}
	}
	if !content.IsArray() {
		dst.quoted(content.String())
		return
	}
	dst.WriteByte('[')
	for _, item := range content.Array() {
		dst.writeToolOutputPart(item)
	}
	dst.WriteByte(']')
}

// Only non-empty string URLs and file IDs identify an image part.
func codexOpenAIToolImageFields(item gjson.Result) (url, fileID, detail string) {
	switch item.Get("type").String() {
	case "image_url":
		// Resolve the full paths independently, including duplicate parent keys.
		return item.Get("image_url.url").Str, item.Get("image_url.file_id").Str, item.Get("image_url.detail").Str
	case "input_image":
		return item.Get("image_url").Str, item.Get("file_id").Str, item.Get("detail").Str
	}
	return "", "", ""
}

func (dst *chatInputWriter) writeToolOutputPart(item gjson.Result) {
	if url, fileID, detail := codexOpenAIToolImageFields(item); url != "" || fileID != "" {
		dst.separator()
		dst.WriteString(`{"type":"input_image"`)
		dst.optionalString("image_url", url)
		dst.optionalString("file_id", fileID)
		dst.optionalString("detail", detail)
		dst.WriteByte('}')
		return
	}
	switch item.Get("type").String() {
	case "text", "input_text", "output_text":
		dst.writeText("tool", item.Get("text").String())
		return
	case "file":
		fileID, data, url := item.Get("file.file_id").Str, item.Get("file.file_data").Str, item.Get("file.file_url").Str
		if fileID != "" || data != "" || url != "" {
			dst.separator()
			dst.WriteString(`{"type":"input_file"`)
			dst.optionalString("file_id", fileID)
			dst.optionalString("file_data", data)
			dst.optionalString("file_url", url)
			dst.optionalString("filename", item.Get("file.filename").Str)
			dst.WriteByte('}')
			return
		}
	}
	// Keep unknown parts losslessly as text instead of discarding tool output.
	text := item.Raw
	if text == "" {
		text = item.String()
	}
	dst.writeText("tool", text)
}
