package live

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

// Only inspect the bounded upstream SDP answer. Negotiating video does not
// tell us how long it was used.
func usesLiveVideo(answer []byte) bool {
	if len(answer) > maxLiveSDP || !bytes.Contains(answer, []byte("\nm=video ")) {
		return false
	}
	_, video, direction, err := mediaVideoSection(string(answer))
	return err == nil && video != nil && direction != "inactive" && direction != "sendonly"
}

// Reuse the sampler across messages on one upstream connection. Only the
// sample is bounded. Reads, including a final read with data and EOF, pass
// through unchanged.
type usageFrame struct {
	source   io.Reader
	data     []byte
	skip     bool
	oversize bool
}

func (f *usageFrame) Read(p []byte) (int, error) {
	n, err := f.source.Read(p)
	if n > 0 {
		_, _ = f.Write(p[:n])
	}
	return n, err
}

// A complete, unescaped leading type can be classified without copying
// its string. Keep ambiguous fragments for the full event parser.
func skipUsagePrefix(p []byte) bool {
	if value, ok := bytes.CutPrefix(p, []byte(`{"type":"`)); ok {
		end := bytes.IndexByte(value, '"')
		return end >= 0 && bytes.IndexByte(value[:end], '\\') < 0 && !usageEventType(string(value[:end]))
	}
	kind := gjson.GetBytes(p, "type")
	return kind.Type == gjson.String && strings.HasSuffix(kind.Raw, "\"") && !usageEventType(kind.Str)
}

func (f *usageFrame) Write(p []byte) (int, error) {
	if f.skip {
		return len(p), nil
	}
	if len(f.data) == 0 && skipUsagePrefix(p) {
		f.skip = true
		return len(p), nil
	}
	if len(p) > mediaDataMessageMaxSize-len(f.data) {
		f.oversize = true
		f.skip = true
		return len(p), nil
	}
	f.data = append(f.data, p...)
	return len(p), nil
}

func (f *usageFrame) complete(meter *sessionUsage) {
	f.source = nil
	if !f.skip {
		meter.observe(f.data)
	} else if f.oversize && meter != nil && meter.speech != nil {
		meter.mu.Lock()
		meter.speech.partial = true
		meter.mu.Unlock()
	}
	f.oversize = false
	clear(f.data)
	f.data, f.skip = f.data[:0], false
}

// The two control paths can carry the same response under different event IDs.
// Retain only the response digest and numeric evidence, never an event or its output.
type usageEvent struct {
	eventID   [sha256.Size]byte
	kind      string
	backend   string
	failure   string
	id        [sha256.Size]byte
	delegated bool
	detail    usage.Detail
	status    string
	duration  liveDuration
	standby   bool
}

type liveDuration struct {
	seconds, active, standby, video *float64
}

func usageEventType(kind string) bool {
	switch kind {
	case "conversation.item.input_audio_transcription.completed", "conversation.item.input_audio_transcription.failed", "error",
		"response.created", "response.done", "response.event", "decision.event", "session.updated",
		"session.started", "session.paused", "session.resumed", "session.usage.updated", "session.closed":
		return true
	}
	return false
}

func parseUsageEvent(data []byte) (usageEvent, bool) {
	if len(data) == 0 || len(data) > mediaDataMessageMaxSize {
		return usageEvent{}, false
	}
	kind := gjson.GetBytes(data, "type").Str
	if !usageEventType(kind) || !json.Valid(data) {
		return usageEvent{}, false
	}
	e := usageEvent{kind: kind}
	if id := gjson.GetBytes(data, "event_id").Str; id != "" {
		e.eventID = sha256.Sum256([]byte(id))
	}
	switch kind {
	case "conversation.item.input_audio_transcription.completed", "conversation.item.input_audio_transcription.failed":
		return usageEvent{}, false
	case "error":
		e.failure = voiceErrorCode(gjson.GetBytes(data, "error.code").Str)
	case "decision.event":
		if e.eventID == ([sha256.Size]byte{}) || gjson.GetBytes(data, "event.type").Str != "decision.completed" {
			return usageEvent{}, false
		}
		e.delegated = true
		e.id = sha256.Sum256([]byte("decision:" + gjson.GetBytes(data, "event_id").Str))
		e.detail, e.status = realtimeTokens(gjson.GetBytes(data, "event.decision.usage"))
		e.detail.ResponseModel = usageModel(gjson.GetBytes(data, "event.decision.model").Str)
	case "session.updated", "session.started":
		for _, kind := range []string{"responses", "decisions"} {
			if name := usageModel(gjson.GetBytes(data, "session.delegation."+kind+".model").Str); name != "" {
				e.backend = name
				break
			}
		}
		e.detail.ResponseModel = usageModel(gjson.GetBytes(data, "session.model").Str)
		e.standby = gjson.GetBytes(data, "session.wake_policy.type").Str == "speech"
	case "session.paused", "session.resumed":
	case "session.usage.updated", "session.closed":
		u := gjson.GetBytes(data, "usage")
		// OAuth WebRTC can report just audio_duration_ms even on a Realtime
		// model. The public API's seconds, including an explicit zero, win.
		e.duration = liveDuration{
			seconds: durationField(u, "seconds", "audio_duration_ms"),
			active:  durationField(u, "active_seconds", "active_duration_ms"),
			standby: durationField(u, "paused_seconds", "paused_duration_ms"),
			video:   durationField(u, "video_seconds", "video_duration_ms"),
		}
		if e.duration.standby == nil {
			e.duration.standby = durationField(u, "standby_seconds", "standby_duration_ms")
		}
		if kind == "session.closed" {
			e.detail.ResponseModel = usageModel(gjson.GetBytes(data, "session.model").Str)
		}
	default:
		prefix := "response"
		if kind == "response.event" {
			e.delegated = true
			e.kind = gjson.GetBytes(data, "event.type").Str
			switch e.kind {
			case "response.created", "response.completed", "response.done", "response.incomplete", "response.failed", "response.cancelled":
			default:
				return usageEvent{}, false
			}
			prefix = "event.response"
		}
		id := gjson.GetBytes(data, prefix+".id").Str
		if strings.TrimSpace(id) == "" {
			return usageEvent{}, false
		}
		e.id = sha256.Sum256([]byte(id))
		if e.kind != "response.created" {
			e.detail, e.status = realtimeTokens(gjson.GetBytes(data, prefix+".usage"))
			e.detail.ResponseModel = usageModel(gjson.GetBytes(data, prefix+".model").Str)
			if e.kind == "response.failed" || gjson.GetBytes(data, prefix+".status").Str == "failed" {
				e.failure = voiceErrorCode(gjson.GetBytes(data, prefix+".status_details.error.code").Str)
			}
		}
	}
	return e, true
}

func usageModel(model string) string {
	if len(model) > 256 || strings.ContainsAny(model, " \t\n\r") {
		return ""
	}
	return model
}

func durationField(u gjson.Result, seconds, millis string) *float64 {
	for _, key := range []string{seconds, millis} {
		v := u.Get(key)
		if v.Type == gjson.Number && v.Num >= 0 && !math.IsInf(v.Num, 0) {
			n := v.Num
			if key == millis {
				n /= 1000
			}
			return &n
		}
	}
	return nil
}

// Realtime uses input_token_details. Delegated Responses use input_tokens_details.
// Read only nonnegative integer counters and preserve explicitly reported zeroes.
func realtimeTokens(u gjson.Result) (usage.Detail, string) {
	var d usage.Detail
	if !u.IsObject() {
		return d, "unknown"
	}
	input, output := u.Get("input_token_details"), u.Get("output_token_details")
	if !input.IsObject() {
		input = u.Get("input_tokens_details")
	}
	if !output.IsObject() {
		output = u.Get("output_tokens_details")
	}
	seen, invalid := false, false
	count := func(node gjson.Result, keys ...string) *int64 {
		for _, key := range keys {
			v := node.Get(key)
			if !v.Exists() || v.Type == gjson.Null {
				continue
			}
			n, err := strconv.ParseInt(v.Raw, 10, 64)
			if v.Type != gjson.Number || err != nil || n < 0 {
				invalid = true
				continue
			}
			seen = true
			return &n
		}
		return nil
	}
	assign := func(dst *int64, value *int64) bool {
		if value == nil {
			return false
		}
		*dst = *value
		return true
	}
	hasInput := assign(&d.InputTokens, count(u, "input_tokens"))
	hasOutput := assign(&d.OutputTokens, count(u, "output_tokens"))
	if !assign(&d.TotalTokens, count(u, "total_tokens")) && d.InputTokens <= math.MaxInt64-d.OutputTokens {
		d.TotalTokens = d.InputTokens + d.OutputTokens
	}
	assign(&d.CachedTokens, count(input, "cached_tokens"))
	assign(&d.CacheCreationTokens, count(input, "cache_creation_tokens", "cache_write_tokens"))
	if !assign(&d.ReasoningTokens, count(output, "reasoning_tokens")) {
		assign(&d.ReasoningTokens, count(u, "reasoning_tokens"))
	}
	d.TextInputTokens = count(input, "text_tokens")
	d.AudioInputTokens = count(input, "audio_tokens")
	d.ImageInputTokens = count(input, "image_tokens")
	d.CachedTextTokens = count(input, "cached_tokens_details.text_tokens", "cached_text_tokens")
	d.CachedAudioTokens = count(input, "cached_tokens_details.audio_tokens", "cached_audio_tokens")
	d.CachedImageTokens = count(input, "cached_tokens_details.image_tokens", "cached_image_tokens")
	d.TextOutputTokens = count(output, "text_tokens")
	d.AudioOutputTokens = count(output, "audio_tokens")
	d.ImageOutputTokens = count(output, "image_tokens")
	switch {
	case !seen:
		return d, "unknown"
	case invalid || !hasInput || !hasOutput || d.InputTokens > math.MaxInt64-d.OutputTokens:
		return d, "partial"
	default:
		return d, "reported"
	}
}

// Sidebands replay a short suffix on every attachment. Retain bounded
// digests for meter events only. Reflected audio has no ID and is ignored.
type usageEventWindow struct {
	ids    map[[sha256.Size]byte]struct{}
	order  [][sha256.Size]byte
	cursor int
}

func (w *usageEventWindow) duplicate(id [sha256.Size]byte) bool {
	if id == ([sha256.Size]byte{}) {
		return false
	}
	if _, exists := w.ids[id]; exists {
		return true
	}
	if w.ids == nil {
		w.ids = make(map[[sha256.Size]byte]struct{})
	}
	if len(w.order) < 256 {
		w.order = append(w.order, id)
	} else {
		delete(w.ids, w.order[w.cursor])
		w.order[w.cursor] = id
		w.cursor = (w.cursor + 1) % len(w.order)
	}
	w.ids[id] = struct{}{}
	return false
}
