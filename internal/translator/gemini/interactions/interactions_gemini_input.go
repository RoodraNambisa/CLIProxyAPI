package interactions

import (
	"fmt"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func appendInteractionsInput(out []byte, input gjson.Result) []byte {
	if !input.Exists() {
		return out
	}
	if input.Type == gjson.String {
		return appendGeminiTextContent(out, "user", input.String())
	}
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool {
			out = appendInteractionsInputItem(out, item, "user")
			return true
		})
		return out
	}
	if steps := input.Get("steps"); steps.Exists() && steps.IsArray() {
		defaultRole := "user"
		if role := input.Get("role").String(); role == "model" || role == "assistant" {
			defaultRole = "model"
		}
		steps.ForEach(func(_, step gjson.Result) bool {
			out = appendInteractionsInputItem(out, step, defaultRole)
			return true
		})
		return out
	}
	return appendInteractionsInputItem(out, input, "user")
}

func appendInteractionsInputItem(out []byte, item gjson.Result, defaultRole string) []byte {
	if item.Type == gjson.String {
		return appendGeminiTextContent(out, defaultRole, item.String())
	}
	if steps := item.Get("steps"); steps.Exists() && steps.IsArray() {
		role := defaultRole
		if itemRole := item.Get("role").String(); itemRole == "model" || itemRole == "assistant" {
			role = "model"
		} else if itemRole == "user" {
			role = "user"
		}
		steps.ForEach(func(_, step gjson.Result) bool {
			out = appendInteractionsInputItem(out, step, role)
			return true
		})
		return out
	}
	stepType := item.Get("type").String()
	switch stepType {
	case "model_output", "thought":
		return appendInteractionsStepContent(out, "model", item, stepType == "thought")
	case "function_call":
		return appendInteractionsFunctionCall(out, item)
	case "function_result":
		return appendInteractionsFunctionResult(out, item)
	case "user_input", "":
		if item.Get("parts").Exists() {
			return appendInteractionsNativeContent(out, item, defaultRole)
		}
		return appendInteractionsContentList(out, defaultRole, item.Get("content"))
	default:
		if item.Get("parts").Exists() {
			return appendInteractionsNativeContent(out, item, defaultRole)
		}
		if item.Get("content").Exists() {
			return appendInteractionsContentList(out, defaultRole, item.Get("content"))
		}
		if text := item.Get("text"); text.Exists() {
			return appendGeminiTextContent(out, defaultRole, text.String())
		}
	}
	return out
}

func appendInteractionsNativeContent(out []byte, item gjson.Result, defaultRole string) []byte {
	parts := item.Get("parts")
	if !parts.Exists() || !parts.IsArray() {
		return out
	}
	role := interactionsGeminiContentRole(item.Get("role").String(), defaultRole)
	contentObj := []byte(`{"role":"","parts":[]}`)
	contentObj, _ = sjson.SetBytes(contentObj, "role", role)
	parts.ForEach(func(_, part gjson.Result) bool {
		partJSON := interactionsNativeGeminiPart(part)
		if len(partJSON) > 0 {
			contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", partJSON)
		}
		return true
	})
	if gjson.GetBytes(contentObj, "parts.#").Int() == 0 {
		return out
	}
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func interactionsGeminiContentRole(role, defaultRole string) string {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "model", "assistant":
		return "model"
	case "user":
		return "user"
	}
	if defaultRole == "model" {
		return "model"
	}
	return "user"
}

func interactionsNativeGeminiPart(part gjson.Result) []byte {
	switch {
	case part.Get("functionResponse").IsObject():
		if value := part.Get("functionResponse.response"); value.Exists() && !value.IsObject() {
			return setGeminiFunctionResult([]byte(part.Raw), value)
		}
		return []byte(part.Raw)
	case part.Get("text").Exists(), part.Get("functionCall").Exists():
		return []byte(part.Raw)
	case part.Get("inlineData").Exists():
		return geminiInlineDataPartJSON(part.Get("inlineData"))
	case part.Get("fileData").Exists():
		return geminiFileDataPartJSON(part.Get("fileData"))
	case part.Get("inline_data").Exists():
		return geminiInlineDataPartJSON(part.Get("inline_data"))
	case part.Get("file_data").Exists():
		return geminiFileDataPartJSON(part.Get("file_data"))
	}
	return nil
}

func appendInteractionsContentPart(out []byte, role string, part gjson.Result) []byte {
	partJSON := interactionsContentPartToGeminiPart(part, false)
	if len(partJSON) == 0 {
		return out
	}
	contentObj := []byte(`{"role":"","parts":[]}`)
	contentObj, _ = sjson.SetBytes(contentObj, "role", role)
	contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", partJSON)
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func interactionsContentPartToGeminiPart(part gjson.Result, thought bool) []byte {
	if text := part.Get("text"); text.Exists() {
		return geminiTextPartJSON(text.String(), thought)
	}
	if inline := part.Get("inline_data"); inline.Exists() {
		return geminiInlineDataPartJSON(inline)
	}
	if inline := part.Get("inlineData"); inline.Exists() {
		return geminiInlineDataPartJSON(inline)
	}
	partType := strings.ToLower(strings.TrimSpace(part.Get("type").String()))
	switch partType {
	case "text":
		if text := part.Get("text"); text.Exists() {
			return geminiTextPartJSON(text.String(), thought)
		}
	case "image", "audio", "video", "document":
		if mime := part.Get("mime_type"); mime.Exists() || part.Get("mimeType").Exists() {
			mimeType := mime.String()
			if mimeType == "" {
				mimeType = part.Get("mimeType").String()
			}
			data := part.Get("data").String()
			if data != "" {
				return geminiInlineDataPartJSON(gjson.Parse(fmt.Sprintf(`{"mime_type":%q,"data":%q}`, mimeType, data)))
			}
		}
		if file := geminiFileDataPartJSON(part); len(file) > 0 {
			return file
		}
		if url := part.Get("url"); url.Exists() {
			return geminiInlineDataPartFromDataURL(url.String())
		}
	case "image_url":
		return geminiInlineDataPartFromDataURL(part.Get("image_url.url").String())
	case "input_audio":
		mimeType := interactionsInputAudioMimeType(part.Get("input_audio.format").String())
		return geminiInlineDataPartJSON(gjson.Parse(fmt.Sprintf(`{"mime_type":%q,"data":%q}`, mimeType, part.Get("input_audio.data").String())))
	case "file":
		filename := part.Get("file.filename").String()
		fileData := part.Get("file.file_data").String()
		ext := ""
		if sp := strings.Split(filename, "."); len(sp) > 1 {
			ext = sp[len(sp)-1]
		}
		if mimeType, ok := misc.MimeTypes[ext]; ok && fileData != "" {
			return geminiInlineDataPartJSON(gjson.Parse(fmt.Sprintf(`{"mime_type":%q,"data":%q}`, mimeType, fileData)))
		}
	}
	return nil
}

func geminiTextPartJSON(text string, thought bool) []byte {
	partJSON := []byte(`{"text":""}`)
	partJSON, _ = sjson.SetBytes(partJSON, "text", text)
	if thought {
		partJSON, _ = sjson.SetBytes(partJSON, "thought", true)
	}
	return partJSON
}

func appendGeminiInlineDataPart(out []byte, role string, inline gjson.Result) []byte {
	mimeType := inline.Get("mime_type").String()
	if mimeType == "" {
		mimeType = inline.Get("mimeType").String()
	}
	data := inline.Get("data").String()
	if mimeType == "" || data == "" {
		return out
	}
	partJSON := geminiInlineDataPartJSON(gjson.Parse(fmt.Sprintf(`{"mimeType":%q,"data":%q}`, mimeType, data)))
	contentObj := []byte(`{"role":"","parts":[]}`)
	contentObj, _ = sjson.SetBytes(contentObj, "role", role)
	contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", partJSON)
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func appendGeminiFileDataPart(out []byte, role, mimeType, fileURI string) []byte {
	if mimeType == "" || fileURI == "" {
		return out
	}
	partJSON := geminiFileDataPartJSON(gjson.Parse(fmt.Sprintf(`{"mimeType":%q,"fileUri":%q}`, mimeType, fileURI)))
	contentObj := []byte(`{"role":"","parts":[]}`)
	contentObj, _ = sjson.SetBytes(contentObj, "role", role)
	contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", partJSON)
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func geminiInlineDataPartJSON(inline gjson.Result) []byte {
	mimeType := inline.Get("mimeType").String()
	if mimeType == "" {
		mimeType = inline.Get("mime_type").String()
	}
	data := inline.Get("data").String()
	if mimeType == "" || data == "" {
		return nil
	}
	partJSON := []byte(`{"inlineData":{"mimeType":"","data":""}}`)
	partJSON, _ = sjson.SetBytes(partJSON, "inlineData.mimeType", mimeType)
	partJSON, _ = sjson.SetBytes(partJSON, "inlineData.data", data)
	return partJSON
}

func geminiFileDataPartJSON(fileData gjson.Result) []byte {
	fileURI := translatorcommon.InteractionsMediaString(fileData, "fileUri", "file_uri", "uri")
	if fileURI == "" {
		return nil
	}
	if strings.HasPrefix(fileURI, "data:") {
		return geminiInlineDataPartFromDataURL(fileURI)
	}
	// Interactions can supply only a URI. Keep the reference without fetching it.
	partJSON, _ := sjson.SetBytes(nil, "fileData.fileUri", fileURI)
	if mimeType := translatorcommon.InteractionsMediaString(fileData, "mimeType", "mime_type"); mimeType != "" {
		partJSON, _ = sjson.SetBytes(partJSON, "fileData.mimeType", mimeType)
	}
	return partJSON
}

func appendGeminiInlineDataFromDataURL(out []byte, role, dataURL string) []byte {
	partJSON := geminiInlineDataPartFromDataURL(dataURL)
	if len(partJSON) == 0 {
		return out
	}
	contentObj := []byte(`{"role":"","parts":[]}`)
	contentObj, _ = sjson.SetBytes(contentObj, "role", role)
	contentObj, _ = sjson.SetRawBytes(contentObj, "parts.-1", partJSON)
	out, _ = sjson.SetRawBytes(out, "contents.-1", contentObj)
	return out
}

func geminiInlineDataPartFromDataURL(dataURL string) []byte {
	if !strings.HasPrefix(dataURL, "data:") {
		return nil
	}
	payload := dataURL[5:]
	pieces := strings.SplitN(payload, ";", 2)
	if len(pieces) != 2 || !strings.HasPrefix(pieces[1], "base64,") {
		return nil
	}
	mimeType := pieces[0]
	data := pieces[1][7:]
	return geminiInlineDataPartJSON(gjson.Parse(fmt.Sprintf(`{"mime_type":%q,"data":%q}`, mimeType, data)))
}

func interactionsInputAudioMimeType(format string) string {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "wav":
		return "audio/wav"
	case "mp3":
		return "audio/mpeg"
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

func geminiInlineDataToInteractionsContent(mimeType, data string) []byte {
	if mimeType == "" || data == "" {
		return nil
	}
	contentType := "document"
	lower := strings.ToLower(mimeType)
	switch {
	case strings.HasPrefix(lower, "image/"):
		contentType = "image"
	case strings.HasPrefix(lower, "audio/"):
		contentType = "audio"
	case strings.HasPrefix(lower, "video/"):
		contentType = "video"
	}
	item := []byte(`{"type":"","mime_type":"","data":""}`)
	item, _ = sjson.SetBytes(item, "type", contentType)
	item, _ = sjson.SetBytes(item, "mime_type", mimeType)
	item, _ = sjson.SetBytes(item, "data", data)
	return item
}

func appendInteractionsContentList(out []byte, role string, content gjson.Result) []byte {
	if !content.Exists() {
		return out
	}
	if content.IsArray() {
		content.ForEach(func(_, part gjson.Result) bool {
			out = appendInteractionsContentPart(out, role, part)
			return true
		})
		return out
	}
	if content.IsObject() {
		return appendInteractionsContentPart(out, role, content)
	}
	if content.Type == gjson.String {
		return appendGeminiTextContent(out, role, content.String())
	}
	return out
}
