package codexaudio

import (
	"context"
	"encoding/base64"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
)

const prefix = `"data:audio/mp4;base64,`

type replacement struct {
	start, end int
	movie      []byte
}

// Normalize rewrites inline user attachments in the effective Codex input.
// Borrowed JSON spans live only for this call. Retries keep their immutable
// input, and a request without affected clips returns the same byte slice.
func Normalize(ctx context.Context, body []byte) ([]byte, error) {
	if !util.ContainsRequestToken(body, `"audio_url"`) && !util.ContainsRequestToken(body, `\u00`) {
		return body, nil
	}
	raw := unsafe.String(unsafe.SliceData(body), len(body))
	input := gjson.Get(raw, "input")
	if !input.IsArray() {
		return body, nil
	}
	var edits []replacement
	var failure error
	remaining := maxAudioBytes
	size := len(body)
	input.ForEach(func(_, item gjson.Result) bool {
		if !item.IsObject() || item.Get("role").Str != "user" {
			return true
		}
		if kind := item.Get("type").Str; kind != "" && kind != "message" {
			return true
		}
		content := item.Get("content")
		if !content.IsArray() {
			return true
		}
		content.ForEach(func(_, part gjson.Result) bool {
			if part.Get("type").Str != "input_audio" {
				return true
			}
			url := part.Get("audio_url")
			mime, data, ok := strings.Cut(url.Str, ",")
			if !ok || !supportedHeader(mime) {
				return true
			}
			movie, err := decodeTrack(ctx, data, &remaining)
			if err != nil {
				failure = err
				return false
			}
			if movie == nil {
				return true
			}
			start, end := url.Index, url.Index+len(url.Raw)
			if start < 0 || end > len(body) || start >= end || raw[start:end] != url.Raw || (len(edits) > 0 && start < edits[len(edits)-1].end) {
				failure = errFrames
				return false
			}
			// Bound the aggregate growth from many very short clips too.
			if len(edits) >= 4096 {
				failure = errLimit
				return false
			}
			edits = append(edits, replacement{start, end, movie})
			size += len(prefix) + base64.StdEncoding.EncodedLen(len(movie)) + 1 - len(url.Raw)
			return true
		})
		return failure == nil
	})
	if failure != nil {
		return nil, failure
	}
	if len(edits) == 0 {
		return body, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]byte, 0, size)
	offset := 0
	for _, edit := range edits {
		out = append(out, body[offset:edit.start]...)
		out = append(out, prefix...)
		out = base64.StdEncoding.AppendEncode(out, edit.movie)
		out = append(out, '"')
		offset = edit.end
	}
	return append(out, body[offset:]...), nil
}

func supportedHeader(header string) bool {
	if len(header) > 32 {
		return false
	}
	switch strings.ToLower(header) {
	case "data:audio/mp4;base64", "data:audio/m4a;base64", "data:audio/x-m4a;base64", "data:audio/aac;base64", "data:audio/x-aac;base64":
		return true
	}
	return false
}
