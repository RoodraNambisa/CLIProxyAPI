package live

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

// Sampling cannot apply backpressure to the next event, or turn a long
// transcript into a short response. Oversize evidence is left unknown.
const audioSampleLimit = 1 << 20

type audioEvidence struct {
	model                                       string
	characters                                  int64
	failed, delivery, stream, skipped, terminal bool
	status                                      string
	seconds                                     float64
	detail                                      usage.Detail
	responseModel                               string
	payload, line                               []byte
}

type flushingAudio struct{ gin.ResponseWriter }

func (w flushingAudio) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	if err == nil {
		w.Flush()
	}
	return n, err
}

func (a *audioEvidence) deliver(c *gin.Context, resp *http.Response) {
	kind, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || !(strings.HasPrefix(kind, "audio/") || kind == "application/octet-stream" || kind == "application/json" || kind == "text/event-stream" || kind == "text/plain" || kind == "text/vtt" || kind == "application/x-subrip") {
		a.failed = true
		writeRealtimeError(c, 502, "Invalid provider audio response", "api_error", "invalid_audio_response")
		return
	}
	a.stream = kind == "text/event-stream"
	c.Header("Content-Type", kind)
	c.Header("Cache-Control", "no-store")
	c.Header("X-Content-Type-Options", "nosniff")
	c.Status(resp.StatusCode)
	var dst io.Writer = c.Writer
	if a.stream {
		dst = io.MultiWriter(flushingAudio{c.Writer}, a)
	} else if kind == "application/json" {
		dst = io.MultiWriter(c.Writer, a)
	}
	n, err := io.Copy(dst, resp.Body)
	if a.stream {
		a.consumeLine(a.line)
		a.consumeEvent()
		if !a.terminal {
			a.failed = true
		}
	} else if kind == "application/json" && !a.skipped {
		a.parseUsage(a.payload)
	}
	clear(a.payload)
	clear(a.line)
	if err != nil || n == 0 || c.Request.Context().Err() != nil || resp.ContentLength > 0 && resp.ContentLength != n {
		a.failed = true
		a.delivery = true
	}
}

func (a *audioEvidence) Write(data []byte) (int, error) {
	n := len(data)
	if !a.stream {
		if len(a.payload)+n > audioSampleLimit {
			a.skipped = true
		}
		if !a.skipped {
			a.payload = append(a.payload, data...)
		}
		return n, nil
	}
	for len(data) > 0 {
		part, rest, found := bytes.Cut(data, []byte{'\n'})
		if len(a.line)+len(part) > audioSampleLimit {
			a.skipped = true
		}
		if !a.skipped {
			a.line = append(a.line, part...)
		} else if len(a.line) < 2 {
			// Retain just enough to recognize an empty CRLF even when its
			// two bytes arrive in separate network reads after an oversize event.
			a.line = append(a.line, part[:min(2-len(a.line), len(part))]...)
		}
		if !found {
			break
		}
		a.consumeLine(a.line)
		a.line = a.line[:0]
		data = rest
	}
	return n, nil
}

func (a *audioEvidence) consumeLine(line []byte) {
	line = bytes.TrimSuffix(line, []byte{'\r'})
	if len(line) == 0 {
		a.consumeEvent()
		return
	}
	value, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok || a.skipped {
		return
	}
	value = bytes.TrimPrefix(value, []byte{' '})
	if len(a.payload)+len(value)+1 > audioSampleLimit {
		a.skipped = true
		return
	}
	if len(a.payload) > 0 {
		a.payload = append(a.payload, '\n')
	}
	a.payload = append(a.payload, value...)
}
func (a *audioEvidence) consumeEvent() {
	if !a.skipped && len(a.payload) > 0 {
		if bytes.Equal(a.payload, []byte("[DONE]")) {
			a.terminal = true
		} else {
			a.parseUsage(a.payload)
		}
	}
	a.payload = a.payload[:0]
	a.skipped = false
}

func (a *audioEvidence) parseUsage(raw []byte) {
	if !json.Valid(raw) {
		a.failed = true
		return
	}
	if a.stream {
		switch gjson.GetBytes(raw, "type").Str {
		case "transcript.text.done", "speech.audio.done", "audio.done":
			a.terminal = true
		case "error", "transcript.text.failed", "speech.audio.failed":
			a.failed = true
			return
		default:
			return
		}
	}
	if gjson.GetBytes(raw, "error").IsObject() {
		a.failed = true
		return
	}
	a.responseModel = usageModel(gjson.GetBytes(raw, "model").Str)
	u := gjson.GetBytes(raw, "usage")
	a.detail, a.status = realtimeTokens(u)
	// A transcript is text output. For synthesis the input is text and
	// output is audio. Do not infer how much prompt accompanied a recording.
	if a.detail.OutputTokens > 0 && a.detail.AudioOutputTokens == nil && a.detail.TextOutputTokens == nil {
		count := a.detail.OutputTokens
		if a.characters > 0 {
			a.detail.AudioOutputTokens = &count
		} else {
			a.detail.TextOutputTokens = &count
		}
	}
	if a.characters > 0 && a.detail.InputTokens > 0 && a.detail.TextInputTokens == nil && a.detail.AudioInputTokens == nil {
		count := a.detail.InputTokens
		a.detail.TextInputTokens = &count
	}
	if seconds := durationField(u, "seconds", "audio_duration_ms"); seconds != nil && *seconds > 0 {
		a.seconds = *seconds
		a.status = "reported"
	} else if seconds := durationField(gjson.ParseBytes(raw), "duration", "duration_ms"); seconds != nil && *seconds > 0 {
		a.seconds = *seconds
		if a.status == "unknown" {
			a.status = "estimated"
		}
	}
}

func (a *audioEvidence) publish(meter *sessionUsage, code int) {
	r := meter.base
	r.Stream = a.stream
	if a.stream {
		r.UpstreamTransport = usage.TransportSSE
	}
	r.Detail = a.detail
	r.ResponseModel = a.responseModel
	r.Failed, r.StatusCode = a.failed, code
	if a.delivery {
		r.FailureStage = "delivery"
	}
	m := &usage.MediaUsage{Kind: "audio", Status: a.status, Project: true}
	if m.Status == "" {
		m.Status = "unknown"
	}
	switch a.model {
	case "gpt-transcribe", "whisper-1":
		m.Kind = "speech"
		m.Seconds = a.seconds
		if m.Seconds <= 0 {
			m.Status = "unknown"
		}
	case "tts-1", "tts-1-hd":
		if !a.failed {
			m.InputCharacters = a.characters
			m.Status = "estimated"
		}
	default:
		if a.detail.TotalTokens == 0 {
			m.Status = "unknown"
		}
	}
	if a.failed && m.Status == "reported" {
		m.Status = "partial"
	}
	r.Media = m
	r.Latency = time.Since(r.RequestedAt)
	meter.manager.Publish(meter.ctx, r)
}
