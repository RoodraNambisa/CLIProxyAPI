package codexaudio

import (
	"context"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
)

const (
	maxDataURL = 50 << 20
	maxSeconds = 20 * 60
)

var (
	errURLSize   = errors.New("Audio data URL exceeds 50 MiB including base64 and the prefix. Split the recording.")
	errDuration  = errors.New("Audio clip exceeds 20 minutes. Split the recording.")
	errEncoding  = errors.New("Invalid inline audio. Supply a base64 data URL or inline base64 audio and its format. Remote URLs are not supported.")
	errContainer = errors.New("Unsupported inline audio format. Use WAV, MP3, M4A, WebM, Ogg or signed 16-bit mono PCM with a sample rate of 8000 to 48000 Hz.")
)

func audioMIME(name string) string {
	if len(name) > 40 {
		return ""
	}
	switch strings.TrimPrefix(strings.ToLower(strings.TrimSpace(name)), "audio/") {
	case "mp3", "mpeg":
		return "audio/mpeg"
	case "wav", "wave", "x-wav":
		return "audio/wav"
	case "mp4", "m4a", "x-m4a":
		return "audio/mp4"
	case "aac", "x-aac":
		return "audio/aac"
	case "ogg", "opus":
		return "audio/ogg"
	case "webm":
		return "audio/webm"
	case "pcm", "pcm16":
		return "audio/pcm"
	}
	return ""
}

type recording struct {
	data, mime                    string
	format, rate, url, breakpoint gjson.Result
	inline                        bool
}

// One traversal per object. Each lookup past a base64 field would otherwise
// rescan the entire recording, even for an already normalized data URL.
func (r *recording) read(obj gjson.Result, top bool) {
	var nested gjson.Result
	obj.ForEach(func(k, v gjson.Result) bool {
		switch k.Str {
		case "input_audio":
			if top {
				r.inline = true
				nested = v
			}
		case "data":
			r.inline = true
			r.data = strings.TrimSpace(v.Str)
		case "format":
			r.format = v
		case "sample_rate":
			r.rate = v
		case "mime_type":
			r.mime = v.Str
		case "prompt_cache_breakpoint":
			if top {
				r.breakpoint = v
			}
		case "audio_url":
			if top {
				r.url = v
			}
		}
		return true
	})
	if top && nested.IsObject() {
		r.read(nested, false)
	}
}

func parseRecording(part gjson.Result) (recording, error) {
	var r recording
	r.read(part, true)
	name := r.format.Str
	if r.format.IsObject() {
		name = r.format.Get("type").Str
		r.rate = r.format.Get("sample_rate")
	}
	if name == "" {
		name = r.mime
	}
	r.mime = audioMIME(name)
	value := r.url.Str
	if value == "" {
		value = r.data
	}
	if len(value) > maxDataURL {
		return r, errURLSize
	}
	if len(value) >= 5 && strings.EqualFold(value[:5], "data:") {
		header, data, ok := strings.Cut(value[5:], ",")
		if !ok || len(header) > 64 || !strings.HasSuffix(strings.ToLower(header), ";base64") {
			return r, errEncoding
		}
		mime := audioMIME(header[:len(header)-len(";base64")])
		if mime == "" || (!strings.Contains(header, "/")) {
			return r, errContainer
		}
		r.mime, r.data = mime, data
	} else if r.url.Str != "" || value == "" {
		return r, errEncoding
	} else {
		r.data = value
		if name == "" {
			r.mime = "audio/wav"
		}
	}
	if r.mime == "" {
		return r, errContainer
	}
	return r, nil
}

func responsesPart(ctx context.Context, part gjson.Result, remaining *int) (replacement, gjson.Result, error) {
	var edit replacement
	rec, err := parseRecording(part)
	if err != nil {
		return edit, part, err
	}
	if rec.mime == "audio/mp4" || rec.mime == "audio/aac" {
		edit.movie, err = decodeTrack(ctx, rec.data, remaining)
		if err != nil {
			return edit, part, err
		}
		if edit.movie != nil {
			rec.mime = "audio/mp4"
			if tooLong(binaryClip(edit.movie)) {
				return edit, part, errDuration
			}
		} else if rec.mime == "audio/aac" {
			return edit, part, errContainer
		}
	}
	edit.encoded = rec.data
	header := "data:" + rec.mime + ";base64,"
	if len(header)+edit.dataSize() > maxDataURL {
		return edit, part, errURLSize
	}
	var format string
	if edit.movie == nil {
		n, err := decodedLength(ctx, rec.data)
		if err != nil {
			return edit, part, err
		}
		if rec.mime == "audio/pcm" {
			rate, err := strconv.Atoi(rec.rate.Raw)
			if err != nil || rate < 8000 || rate > 48000 || n%2 != 0 {
				return edit, part, errContainer
			}
			if n > maxSeconds*rate*2 {
				return edit, part, errDuration
			}
			format = `,"format":{"type":"audio/pcm","sample_rate":` + rec.rate.Raw + `}`
		} else if (rec.mime == "audio/mp4" || rec.mime == "audio/wav") && tooLong(encodedClip{rec.data, n}) {
			return edit, part, errDuration
		}
	}
	// Preserve valid Responses URL parts, including future siblings. For Chat
	// inputs remove the nested copy and retain the cache breakpoint, if any.
	direct := rec.url.Str != "" && !rec.inline
	if direct && (!rec.format.Exists() && rec.mime != "audio/pcm" || rec.format.IsObject() && rec.format.Get("type").Str == rec.mime) {
		if edit.movie != nil {
			edit.head, edit.tail = prefix, `"`
		}
		return edit, rec.url, nil
	}
	edit.head = `{"type":"input_audio","audio_url":"` + header
	edit.tail = `"` + format
	if bp := rec.breakpoint; bp.Exists() {
		edit.tail += `,"prompt_cache_breakpoint":` + bp.Raw
	}
	edit.tail += "}"
	return edit, part, nil
}

// Validate before splicing unescaped base64 into JSON without allocating
// another decoded recording. Accept both padded and unpadded encodings.
func decodedLength(ctx context.Context, s string) (int, error) {
	raw := strings.TrimRight(s, "=")
	if len(raw) == 0 || len(raw)%4 == 1 || len(s)-len(raw) > 2 || len(raw) != len(s) && len(s)%4 != 0 {
		return 0, errEncoding
	}
	for i := 0; i < len(raw); i++ {
		if i&0xfffff == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		c := raw[i]
		if !('A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '+' || c == '/') {
			return 0, errEncoding
		}
	}
	return base64.RawStdEncoding.DecodedLen(len(raw)), nil
}
