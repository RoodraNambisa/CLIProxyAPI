package live

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// The standard transcription handshake has no model. Bind the first update
// to one published model on this lease. Never switch credentials mid-socket.
type transcriptionInput struct {
	model, requested string
	allow            func(string) bool
	bound            bool
	frame            bytes.Buffer
}

var errTranscription = errors.New("invalid transcription update")

func (in *transcriptionInput) check(kind int, r io.Reader, meter *sessionUsage) (io.Reader, error) {
	const maxFrame = 24 << 20
	if kind != websocket.TextMessage {
		return nil, errTranscription
	}
	in.frame.Reset()
	n, err := in.frame.ReadFrom(io.LimitReader(r, maxFrame+1))
	if err != nil || n > maxFrame {
		return nil, errTranscription
	}
	data := in.frame.Bytes()
	if !json.Valid(data) {
		return nil, errTranscription
	}
	// The hot path needs neither a map nor a second copy of the PCM payload.
	if audio, ok := bytes.CutPrefix(data, []byte(`{"type":"input_audio_buffer.append","audio":"`)); in.bound && ok {
		if value, ok := bytes.CutSuffix(audio, []byte(`"}`)); ok && !bytes.ContainsAny(value, `"\`) {
			return bytes.NewReader(data), nil
		}
	}
	msg := liveFields(data)
	switch liveString(msg["type"]) {
	case "input_audio_buffer.append", "input_audio_buffer.commit", "input_audio_buffer.clear", "session.close":
		if !in.bound {
			return nil, errTranscription
		}
	case "session.update":
		if n > mediaDataMessageMaxSize {
			return nil, errTranscription
		}
		session := liveFields(msg["session"])
		if session == nil || session["model"] != nil || session["input_audio_transcription"] != nil || (session["type"] != nil && liveString(session["type"]) != "transcription") {
			return nil, errTranscription
		}
		fields := session
		for _, key := range []string{"audio", "input", "transcription"} {
			if fields[key] == nil {
				fields = nil
				break
			}
			fields = liveFields(fields[key])
			if fields == nil {
				return nil, errTranscription
			}
		}
		model := liveString(fields["model"])
		if model == "" {
			if !in.bound || fields["model"] != nil {
				return nil, errTranscription
			}
		} else {
			if model != in.requested && model != in.model {
				if in.bound || in.allow == nil || !in.allow(model) {
					return nil, errTranscription
				}
				in.model, in.requested = model, model
			}
			if model != in.model {
				data, err = sjson.SetBytes(data, "session.audio.input.transcription.model", in.model)
				if err != nil {
					return nil, errTranscription
				}
			}
			in.bound = true
			meter.mu.Lock()
			meter.base.Model = in.model
			meter.mu.Unlock()
		}
	default:
		return nil, errTranscription
	}
	return bytes.NewReader(data), nil
}

// One writer per direction, joined by relayWebsockets before settlement.
// Only the downstream pump updates bytes and truncated. Upstream counters
// never depend on duration numbers supplied by a caller.
type speechUsage struct {
	bytes     int64
	truncated bool
	seen      map[[32]byte]struct{}
	seconds   float64
	partial   bool
	snapshot  *float64
	final     bool
}

type speechSample struct{ b *bytes.Buffer }

func (w speechSample) Write(p []byte) (int, error) {
	if room := mediaDataMessageMaxSize + 1 - w.b.Len(); room > 0 {
		w.b.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

func validSpeechBase64(audio string) bool {
	if len(audio) == 0 || len(audio)%4 != 0 {
		return false
	}
	body := strings.TrimRight(audio, "=")
	if len(audio)-len(body) > 2 {
		return false
	}
	for i := 0; i < len(body); i++ {
		c := body[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '+' || c == '/') {
			return false
		}
	}
	return true
}

// Translation uses mono PCM16 at 24 kHz. Count only complete uploads.
// Oversized frames still pass through, but cannot produce an exact estimate.
func (s *speechUsage) sent(data []byte) {
	if len(data) > mediaDataMessageMaxSize || !json.Valid(data) {
		s.truncated = true
		return
	}
	if gjson.GetBytes(data, "type").Str != "session.input_audio_buffer.append" {
		return
	}
	audio := gjson.GetBytes(data, "audio").Str
	if !validSpeechBase64(audio) {
		s.truncated = true
		return
	}
	n := base64.StdEncoding.DecodedLen(len(audio)) - (len(audio) - len(strings.TrimRight(audio, "=")))
	if n <= 0 || n%2 != 0 {
		s.truncated = true
		return
	}
	s.bytes += int64(n)
}

func (s *speechUsage) observe(data []byte) {
	if !json.Valid(data) {
		return
	}
	k := gjson.GetBytes(data, "type").Str
	switch k {
	case "error", "conversation.item.input_audio_transcription.failed":
		s.partial = true
	case "session.closed", "session.usage.updated":
		seconds := durationField(gjson.GetBytes(data, "usage"), "seconds", "audio_duration_ms")
		if seconds != nil && !s.final {
			s.snapshot = seconds
			s.final = k == "session.closed"
		}
	case "conversation.item.input_audio_transcription.completed":
		id := gjson.GetBytes(data, "item_id").Str
		if id == "" || len(s.seen) >= maxSessionResponses {
			s.partial = true
			return
		}
		key := sha256.Sum256([]byte(id + "\x00" + gjson.GetBytes(data, "content_index").String()))
		if _, ok := s.seen[key]; ok {
			return
		}
		if s.seen == nil {
			s.seen = make(map[[32]byte]struct{})
		}
		seconds := durationField(gjson.GetBytes(data, "usage"), "seconds", "audio_duration_ms")
		if seconds == nil {
			s.partial = true
			return
		}
		s.seen[key] = struct{}{}
		s.seconds += *seconds
	}
}

func (s *speechUsage) media() *usage.MediaUsage {
	m := &usage.MediaUsage{Kind: "speech", Status: "reported"}
	switch {
	case s.final:
		m.Seconds = *s.snapshot
		return m
	case len(s.seen) > 0:
		m.Seconds = s.seconds
	case s.snapshot != nil:
		m.Seconds = *s.snapshot
		m.Status = "partial"
	case s.bytes > 0:
		m.Seconds = float64(s.bytes) / 48000
		m.Status = "estimated"
	default:
		m.Status = "unknown"
		return m
	}
	if s.partial || s.truncated {
		m.Status = "partial"
	}
	return m
}
