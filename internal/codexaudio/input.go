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
	start, end          int
	head, encoded, tail string
	movie               []byte
}

func (r replacement) dataSize() int {
	if r.movie != nil {
		return base64.StdEncoding.EncodedLen(len(r.movie))
	}
	return len(r.encoded)
}

// Normalize leaves the attachment schema of a custom gateway intact. Only
// positively identified inline user ADTS recordings need a new container.
func Normalize(ctx context.Context, body []byte) ([]byte, error) {
	return normalize(ctx, body, false)
}

// NormalizeResponses adapts Chat or Responses audio to the official input
// contract after policy has selected the effective input for this attempt.
func NormalizeResponses(ctx context.Context, body []byte) ([]byte, error) {
	return normalize(ctx, body, true)
}

func MayContainAudio(body []byte) bool {
	return util.ContainsRequestToken(body, `"input_audio"`) || util.ContainsRequestToken(body, `\u00`)
}

// HasAudio distinguishes actual attachments from examples in text and schemas.
func HasAudio(body []byte) bool {
	if !MayContainAudio(body) {
		return false
	}
	found := false
	visitParts(unsafe.String(unsafe.SliceData(body), len(body)), true, func(gjson.Result) bool { found = true; return false })
	return found
}

func visitParts(raw string, tools bool, visit func(gjson.Result) bool) {
	input := gjson.Get(raw, "input")
	if !input.IsArray() {
		return
	}
	input.ForEach(func(_, item gjson.Result) bool {
		var parts gjson.Result
		switch item.Get("type").Str {
		case "", "message":
			if item.Get("role").Str != "user" {
				return true
			}
			parts = item.Get("content")
		case "function_call_output", "custom_tool_call_output":
			if !tools {
				return true
			}
			parts = item.Get("output")
		default:
			return true
		}
		more := true
		if parts.IsArray() {
			parts.ForEach(func(_, part gjson.Result) bool {
				if part.Get("type").Str == "input_audio" {
					more = visit(part)
				}
				return more
			})
		}
		return more
	})
}

// Only the final splice copies the enclosing request. Unchanged inputs and
// already adapted attachments retain their exact bytes across retries.
func normalize(ctx context.Context, body []byte, official bool) ([]byte, error) {
	if !MayContainAudio(body) {
		return body, nil
	}
	raw := unsafe.String(unsafe.SliceData(body), len(body))
	var edits []replacement
	var failure error
	remaining, size := maxAudioBytes, len(body)
	visitParts(raw, official, func(part gjson.Result) bool {
		if failure = ctx.Err(); failure != nil {
			return false
		}
		var edit replacement
		var src gjson.Result
		if official {
			edit, src, failure = responsesPart(ctx, part, &remaining)
		} else {
			src = part.Get("audio_url")
			mime, data, ok := strings.Cut(src.Str, ",")
			if !ok || !supportedHeader(mime) {
				return true
			}
			edit.movie, failure = decodeTrack(ctx, data, &remaining)
			if edit.movie != nil {
				edit.head, edit.tail = prefix, `"`
			}
		}
		if failure != nil {
			return false
		}
		if edit.head == "" {
			return true
		}
		edit.start, edit.end = src.Index, src.Index+len(src.Raw)
		if edit.start < 0 || edit.end > len(body) || edit.start >= edit.end || raw[edit.start:edit.end] != src.Raw || (len(edits) > 0 && edit.start < edits[len(edits)-1].end) {
			failure = errFrames
			return false
		}
		if len(edits) >= 4096 {
			failure = errLimit
			return false
		}
		edits = append(edits, edit)
		size += len(edit.head) + edit.dataSize() + len(edit.tail) - len(src.Raw)
		return true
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
		out = append(out, edit.head...)
		if edit.movie != nil {
			out = base64.StdEncoding.AppendEncode(out, edit.movie)
		} else {
			out = append(out, edit.encoded...)
		}
		out = append(out, edit.tail...)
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
