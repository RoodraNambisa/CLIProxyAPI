package openai

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/tidwall/gjson"
)

// responseSequence belongs to one downstream stream. Missing sequence numbers
// are meaningful (e.g. out-of-band quota updates), so never count frames.
type responseSequence struct{ dropped int64 }

func privateResponseEvent(kind string, codex bool) bool {
	switch kind {
	case "response.subscription_usage", "codex.rate_limits":
		return true
	case "response.metadata":
		return !codex
	}
	return strings.HasPrefix(kind, "responsesapi.") || !codex && strings.HasPrefix(kind, "codex.")
}

// project borrows the input on the hot path. Only replace the number, never
// decode or re-serialize a large tool result or change unrelated numeric IDs.
func (s *responseSequence) project(payload []byte, kind string, drop bool) ([]byte, bool) {
	if kind == "response.created" {
		s.dropped = 0
	}
	if !drop && s.dropped == 0 {
		return payload, false
	}
	if drop && !json.Valid(payload) {
		return nil, false
	}
	seq := gjson.Get(websocketTranscriptView(payload), "sequence_number")
	if seq.Type != gjson.Number {
		return payload, false
	}
	value, err := strconv.ParseInt(seq.Raw, 10, 64)
	if err != nil || value < 0 {
		return payload, false
	}
	if drop {
		s.dropped++
		return nil, false
	}
	if value == 0 || seq.Index <= 0 || seq.Index+len(seq.Raw) > len(payload) {
		return payload, false
	}
	out := make([]byte, 0, len(payload))
	out = append(out, payload[:seq.Index]...)
	out = strconv.AppendInt(out, max(0, value-s.dropped), 10)
	return append(out, payload[seq.Index+len(seq.Raw):]...), true
}

func responseEventHeader(frame []byte) string {
	var name string
	for _, line := range handlers.SplitSSELines(frame) {
		if v, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("event:")); ok {
			name = strings.TrimSpace(websocketTranscriptView(v))
		}
	}
	return name
}

func replaceResponseEvent(frame []byte, kind string) []byte {
	var out bytes.Buffer
	out.Grow(len(frame) + len(kind) + 10)
	if kind != "" && !strings.ContainsAny(kind, "\r\n\x00") {
		out.WriteString("event: ")
		out.WriteString(kind)
		out.WriteByte('\n')
	}
	for _, line := range handlers.SplitSSELines(frame) {
		field := bytes.TrimSpace(line)
		if len(field) == 0 || bytes.HasPrefix(field, []byte("event:")) {
			continue
		}
		out.Write(line)
		out.WriteByte('\n')
	}
	out.WriteByte('\n')
	return out.Bytes()
}

// A payload type outranks a stale event header. Keep an explicit error
// envelope when a terminal payload or its structured error corroborates it.
func responseErrorEvent(kind string) bool {
	return kind == "error" || kind == "response.failed" || kind == "response.error"
}
func (f *responsesSSEFramer) projectFrame(frame, payload []byte) ([]byte, []byte, bool) {
	if f.imagePassthroughEnabled() {
		return frame, payload, true
	}
	header := responseEventHeader(frame)
	kind := strings.TrimSpace(gjson.Get(websocketTranscriptView(payload), "type").Str)
	if kind == "" {
		kind = header
	}
	drop := privateResponseEvent(kind, f.codexClient) || privateResponseEvent(header, f.codexClient)
	projected, changed := f.sequence.project(payload, kind, drop)
	if drop {
		return nil, nil, false
	}
	if changed {
		frame = responsesSSEFrameWithData(frame, projected)
		payload = projected
	}
	if header != "" && kind != "" && header != kind && (responsesSSETerminalEvent(header) || responsesSSETerminalEvent(kind)) && !(responseErrorEvent(header) && responsesSSETerminalEvent(kind)) {
		frame = replaceResponseEvent(frame, kind)
	}
	return frame, payload, true
}
