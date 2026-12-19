package codexvideo

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"strings"
	"unicode"

	"github.com/tidwall/gjson"
)

var errClientMedia = turnError{"invalid client video result: check metadata, requested modalities, ordered timestamps and inline JPEG, PNG, WAV or M4A data URLs"}

type clientMetadata struct {
	Duration float64 `json:"duration_seconds"`
	clientSize
	SourceFPS float64 `json:"source_fps"`
	HasAudio  *bool   `json:"has_audio"`
}

type clientMedia struct {
	sources    map[string]clientMetadata
	frames     int
	audioBytes int64
}

// Diagnostics cross the client/model boundary in both directions. Replace a
// sensitive diagnostic as a whole so partial paths or credentials cannot leak.
// Never apply this to user text, public IDs, or typed media.
func sensitiveDiagnostic(text string) bool {
	if len(text) > 2048 || strings.ContainsAny(text, "\\\r\n") {
		return true
	}
	lower := strings.ToLower(text)
	for word := range strings.FieldsFuncSeq(lower, func(r rune) bool {
		return unicode.IsSpace(r) || strings.ContainsRune("=,;'\"[]()<>", r)
	}) {
		if strings.HasPrefix(word, "/") || strings.HasPrefix(word, "file:") ||
			strings.HasPrefix(word, "data:") || strings.HasPrefix(word, "sk-") {
			return true
		}
	}
	for _, marker := range []string{
		":/", "~/", "./", "base64", "authorization", "bearer ", "api_key", "api-key", "token=", "sig=", "secret", "private",
		"cpa_video_", "ffmpeg", "ffprobe", "libav", "avcodec", "traceback", "decoder error",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// Inline audio already in the conversation shares the decoded-byte budget.
// Leave other tools' content and media type validation to the regular route.
func (m *clientMedia) countAudio(part gjson.Result) error {
	data := part.Get("input_audio.data").Str
	if header, encoded, ok := strings.Cut(part.Get("audio_url").Str, ","); ok && strings.HasPrefix(header, "data:") && strings.HasSuffix(header, ";base64") {
		data = encoded
	}
	m.audioBytes += int64(base64.RawStdEncoding.DecodedLen(len(strings.TrimRight(data, "="))))
	if m.audioBytes > 64<<20 {
		return errClientLimit
	}
	return nil
}

// Validate base64 incrementally. The proxy never opens or decodes the media.
func (m *clientMedia) dataURL(url string, audio bool) error {
	header, data, ok := strings.Cut(url, ",")
	if !ok || len(data) < 4 || len(header) > 64 || len(data)%4 != 0 || strings.ContainsAny(data, "\r\n") || strings.Contains(data[:len(data)-2], "=") {
		return errClientMedia
	}
	switch strings.ToLower(header) {
	case "data:image/jpeg;base64", "data:image/png;base64":
		if audio {
			return errClientMedia
		}
		if len(data) > base64.StdEncoding.EncodedLen(50<<20) {
			return errClientLimit
		}
	case "data:audio/wav;base64", "data:audio/x-wav;base64", "data:audio/mp4;base64", "data:audio/m4a;base64", "data:audio/x-m4a;base64":
		if !audio {
			return errClientMedia
		}
		if len(url) > 50<<20 {
			return errClientLimit
		}
	default:
		return errClientMedia
	}
	n, err := io.Copy(io.Discard, base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(data)))
	if err != nil || n == 0 {
		return errClientMedia
	}
	if audio {
		m.audioBytes += n
		if m.audioBytes > 64<<20 {
			return errClientLimit
		}
	} else if n > 50<<20 {
		return errClientLimit
	}
	return nil
}

func (m *clientMedia) output(call clientCall, result gjson.Result) (string, error) {
	header := `{"type":"function_call_output","call_id":` + clientText(call.id) + `,"output":`
	if result.Type == gjson.String {
		if len(result.Str) > 2048 || strings.TrimSpace(result.Str) == "" {
			return "", errClientMedia
		}
		if sensitiveDiagnostic(result.Str) {
			return header + `"Video data unavailable. Please request a shorter segment."}`, nil
		}
		return header + result.Raw + "}", nil
	}
	if !clientObject(result) {
		return "", errClientMedia
	}
	if call.kind == "video_metadata_call" {
		var meta clientMetadata
		if len(result.Raw) > clientArgsLimit || json.Unmarshal([]byte(result.Raw), &meta) != nil || !meta.valid() || meta.Duration <= 0 || meta.Duration > 1e9 || meta.SourceFPS <= 0 || meta.SourceFPS > 1000 || meta.HasAudio == nil {
			return "", errClientMedia
		}
		if m.sources == nil {
			m.sources = make(map[string]clientMetadata)
		}
		m.sources[call.args.VideoID] = meta
		raw, _ := json.Marshal(meta)
		return header + clientText(string(raw)) + "}", nil
	}
	source, known := m.sources[call.args.VideoID]
	frames, audio := result.Get("frames"), result.Get("audio")
	var images []gjson.Result
	if frames.Type != gjson.Null {
		if !frames.IsArray() {
			return "", errClientMedia
		}
		var err error
		images, err = clientList(frames, clientFrameLimit-m.frames)
		if err != nil {
			return "", err
		}
		m.frames += len(images)
	}
	wantAudio := call.audio && (!known || *source.HasAudio)
	hasAudio := audio.Type != gjson.Null
	if (len(images) > 0) != (call.args.Frames != nil) || hasAudio && !wantAudio || !hasAudio && (len(images) == 0 || wantAudio && known) {
		return "", errClientMedia
	}
	// Keep data URLs in typed content paired with their call. In particular,
	// never stringify a media result into tool text or a user instruction.
	var out strings.Builder
	out.Grow(len(header) + len(result.Raw) + 128*len(images) + 128)
	out.WriteString(header)
	out.WriteByte('[')
	start, end := *call.args.Start, *call.args.End
	if known {
		end = min(end, source.Duration)
	}
	last := -1.0
	for i, frame := range images {
		ts := frame.Get("timestamp_seconds")
		if !clientObject(frame) || ts.Type != gjson.Number || len(ts.Raw) > 64 || ts.Num < start || ts.Num >= end || ts.Num <= last {
			return "", errClientMedia
		}
		last = ts.Num
		url := frame.Get("image_url").Str
		if err := m.dataURL(url, false); err != nil {
			return "", err
		}
		if i > 0 {
			out.WriteByte(',')
		}
		out.WriteString(`{"type":"input_text","text":"Frame at timestamp_seconds=` + ts.Raw + `"},{"type":"input_image","image_url":"`)
		out.WriteString(url)
		out.WriteString(`"}`)
	}
	if hasAudio {
		ts := audio.Get("start_seconds")
		if !clientObject(audio) || ts.Type != gjson.Number || len(ts.Raw) > 64 || ts.Num != start || ts.Num >= end {
			return "", errClientMedia
		}
		url := audio.Get("audio_url").Str
		if err := m.dataURL(url, true); err != nil {
			return "", err
		}
		if len(images) > 0 {
			out.WriteByte(',')
		}
		out.WriteString(`{"type":"input_text","text":"Audio from start_seconds=` + ts.Raw + `"},{"type":"input_audio","audio_url":"`)
		out.WriteString(url)
		out.WriteString(`"}`)
	}
	out.WriteString("]}")
	return out.String(), nil
}
