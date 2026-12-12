package common

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func IsNanoBanana3(model string) bool {
	return strings.EqualFold(strings.TrimPrefix(model, "models/"), "gemini-nano-banana-3")
}

type InvalidNanoMask struct{}

func (InvalidNanoMask) Error() string {
	return "input_image_mask requires a valid image and a base image"
}
func (InvalidNanoMask) StatusCode() int      { return 400 }
func (InvalidNanoMask) SkipAuthResult() bool { return true }

func nanoField(value gjson.Result, keys ...string) string {
	for _, key := range keys {
		if v := value.Get(key); v.Type == gjson.String && v.String() != "" {
			return strings.TrimSpace(v.String())
		}
	}
	return ""
}

// NanoImagePart keeps URLs as file references and never downloads client input.
func NanoImagePart(input gjson.Result) []byte {
	ref := nanoField(input, "image_url.url", "image_url", "url")
	if ref == "" {
		return nil
	}
	mime := "image/png"
	if strings.HasPrefix(ref, "data:") {
		media, payload, ok := strings.Cut(ref[5:], ";base64,")
		if !ok || !strings.HasPrefix(media, "image/") || payload == "" {
			return nil
		}
		ref, mime = payload, media
	} else if u, err := url.Parse(ref); err == nil && u.Host != "" && (u.Scheme == "gs" || u.Scheme == "https" || u.Scheme == "http") {
		out, _ := sjson.SetBytes(nil, "fileData.fileUri", ref)
		return out
	}
	if n, err := io.Copy(io.Discard, base64.NewDecoder(base64.StdEncoding, strings.NewReader(ref))); err != nil || n == 0 {
		return nil
	}
	out, _ := sjson.SetBytes(nil, "inline_data.mime_type", mime)
	out, _ = sjson.SetBytes(out, "inline_data.data", ref)
	return out
}

func nanoMask(body []byte, mask gjson.Result) []byte {
	part := NanoImagePart(mask)
	if len(part) == 0 {
		return nil
	}
	last, baseTurn, baseIndex := -1, -1, -1
	var base []byte
	for i, turn := range gjson.GetBytes(body, "contents").Array() {
		if turn.Get("role").String() != "user" {
			continue
		}
		last = i
		for j, p := range turn.Get("parts").Array() {
			mime := nanoField(p, "inline_data.mime_type", "inlineData.mimeType")
			if strings.HasPrefix(mime, "image/") || p.Get("fileData.fileUri").Exists() {
				baseTurn, baseIndex, base = i, j, []byte(p.Raw)
				break
			}
		}
	}
	if baseTurn < 0 {
		return nil
	}
	path := fmt.Sprintf("contents.%d.parts.", last)
	location := "-1"
	if last == baseTurn {
		location = fmt.Sprint(baseIndex)
	}
	base, _ = sjson.SetBytes(base, "imageMetadata.referenceType", "BASE_IMAGE")
	body, _ = sjson.SetRawBytes(body, path+location, base)
	part, _ = sjson.SetBytes(part, "imageMetadata.referenceType", "MASK")
	body, _ = sjson.SetRawBytes(body, path+"-1", part)
	return body
}

// NanoImageRequest is restricted to Nano Banana 3. The byte-only translator
// returns nil for invalid masks so the executor can reject before dispatch.
func NanoImageRequest(root gjson.Result, body []byte) []byte {
	choice := nanoField(root, "tool_choice.type", "tool_choice")
	var tool gjson.Result
	if choice == "" || choice == "auto" || choice == "required" || choice == "image_generation" {
		tool = root.Get(`tools.#(type=="image_generation")`)
	}
	var mods []string
	for _, mod := range root.Get("modalities").Array() {
		if value := strings.ToUpper(mod.String()); value == "IMAGE" || value == "TEXT" {
			mods = append(mods, value)
		}
	}
	if tool.Exists() {
		if mask := tool.Get("input_image_mask"); mask.Exists() && mask.Type != gjson.Null {
			body = nanoMask(body, mask)
			if len(body) == 0 {
				return nil
			}
		}
		if count := tool.Get("n"); count.Type == gjson.Number && count.Int() > 1 {
			body, _ = sjson.SetBytes(body, "generationConfig.candidateCount", count.Int())
		}
		if len(mods) == 0 {
			if choice != "image_generation" {
				mods = append(mods, "TEXT")
			}
			mods = append(mods, "IMAGE")
		}
		if choice == "image_generation" {
			body, _ = sjson.DeleteBytes(body, "toolConfig.functionCallingConfig")
		}
	}
	if len(mods) > 0 {
		body, _ = sjson.SetBytes(body, "generationConfig.responseModalities", mods)
	}
	const prefix = "generationConfig.imageConfig."
	for _, source := range []gjson.Result{tool, root.Get("imageConfig"), root.Get("image_config")} {
		if !source.IsObject() {
			continue
		}
		size := nanoField(source, "image_size", "imageSize", "resolution", "size")
		if w, h := source.Get("width").Int(), source.Get("height").Int(); w > 0 && h > 0 {
			size = fmt.Sprintf("%dx%d", w, h)
		}
		if size != "" && size != "auto" {
			if strings.HasSuffix(strings.ToLower(size), "k") {
				size = strings.ToUpper(size)
			} else {
				size = strings.ToLower(size)
			}
			body, _ = sjson.SetBytes(body, prefix+"imageSize", size)
		}
		if ratio := nanoField(source, "aspectRatio", "aspect_ratio"); ratio != "" {
			body, _ = sjson.SetBytes(body, prefix+"aspectRatio", ratio)
		}
		for _, field := range []string{"background", "task"} {
			if v := nanoField(source, field); v != "" {
				body, _ = sjson.SetBytes(body, prefix+field, strings.ToUpper(strings.ReplaceAll(v, "-", "_")))
			}
		}
		if format := strings.ToLower(nanoField(source, "output_format", "imageOutputOptions.mimeType", "image_output_options.mime_type")); format != "" {
			switch format {
			case "svg":
				format = "image/svg+xml"
			case "jpg":
				format = "image/jpeg"
			case "png", "webp", "gif", "jpeg":
				format = "image/" + format
			}
			if strings.HasPrefix(format, "image/") {
				body, _ = sjson.SetBytes(body, prefix+"imageOutputOptions.mimeType", format)
			}
		}
		for _, field := range []string{"output_compression", "imageOutputOptions.compressionQuality", "image_output_options.compression_quality"} {
			if quality := source.Get(field); quality.Type == gjson.Number {
				body, _ = sjson.SetBytes(body, prefix+"imageOutputOptions.compressionQuality", quality.Int())
				break
			}
		}
	}
	return body
}
