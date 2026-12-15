package helps

import (
	"bytes"
	"unsafe"

	"github.com/tidwall/gjson"
)

// ObserveResponsesUsage consumes one validated JSON event. The reporter owns
// model/tier evidence. Only token snapshots replace the buffered counts, even
// when an upstream corrects a prior estimate to zero.
func (b *StreamUsageBuffer) ObserveResponsesUsage(data []byte) {
	if b == nil || !bytes.Contains(data, openAIStreamUsageMarker) && !bytes.Contains(data, []byte(`\u00`)) {
		return
	}
	// Visit both envelopes in one pass so a large response.output is only
	// skipped once. Keep the same top-level precedence as ParseOpenAIStreamUsage.
	var top, nested []byte
	cursor := codexUsageCursor(data)
	cursor.object(func(key string) {
		if key == "response" {
			cursor.object(func(field string) {
				if value := cursor.value(); field == "usage" && nested == nil {
					nested = value
				}
			})
		} else if value := cursor.value(); key == "usage" && top == nil {
			top = value
		}
	})
	node := gjson.Parse(unsafe.String(unsafe.SliceData(top), len(top)))
	if !hasOpenAIStyleUsageTokenFields(node) {
		node = gjson.Parse(unsafe.String(unsafe.SliceData(nested), len(nested)))
		if !hasOpenAIStyleUsageTokenFields(node) {
			return
		}
	}
	detail := parseOpenAIStyleUsageNode(node)
	media := b.detail.ModalityTokens
	media.Overlay(detail.ModalityTokens)
	detail.ModalityTokens = media
	b.detail, b.ok = detail, true
}

// A failed envelope without an error object can still carry the entire output.
// Do not expose that output as a fallback error message.
func OpenAICompatResponsesError(err error) error {
	protocol, ok := err.(streamProtocolError)
	if !ok || protocol.body == "" {
		return err
	}
	root := gjson.Parse(protocol.body)
	if root.Get("type").Str == "response.failed" && !root.Get("response.error").IsObject() && !root.Get("error").IsObject() {
		return streamProtocolError{provider: protocol.provider, status: protocol.status, message: "upstream response failed"}
	}
	return err
}

// OpenAICompatResponsesFrame returns an owned frame for one parsed event.
// A nil frame denotes adjacent JSON records without a separating blank line.
// The tracker accepts successful envelopes only. Reject other terminal states
// here, before a misleading completion can reach the downstream SSE framer.
func OpenAICompatResponsesFrame(frame, data []byte, success bool) ([]byte, error) {
	raw := unsafe.String(unsafe.SliceData(data), len(data))
	kind := gjson.Get(raw, "type")
	switch kind.Str {
	case "response.cancelled", "response.canceled":
		return nil, openAIFramingError("upstream response cancelled", nil)
	case "response.completed", "response.done", "response.incomplete":
		status := gjson.Get(raw, "response.status")
		if !success {
			if code := CodexTerminalHTTPStatus(data); code != 0 || status.Str == "failed" || CodexTerminalErrorNode(data).Exists() {
				return nil, streamProtocolError{provider: "openai-compatible", message: "upstream response failed", status: code}
			}
			if status.Str == "cancelled" || status.Str == "canceled" {
				return nil, openAIFramingError("upstream response cancelled", nil)
			}
			return nil, openAIFramingError("invalid upstream Responses terminal", nil)
		}
		if status.Exists() && status.Type != gjson.String || kind.Str == "response.incomplete" && status.Str == "completed" {
			return nil, openAIFramingError("invalid upstream Responses status", nil)
		}
		want := "response.completed"
		if kind.Str == "response.incomplete" || status.Str == "incomplete" {
			want = "response.incomplete"
		}
		return compatTerminalFrame(frame, data, kind, want), nil
	}
	if frame != nil {
		return bytes.Clone(frame), nil
	}
	out := make([]byte, 0, len(data)+8)
	out = append(out, "data: "...)
	out = append(out, data...)
	return append(out, '\n', '\n'), nil
}

// Preserve IDs, retry hints, comments and line endings. For an alias, use the
// parser's joined JSON and replace just its top-level type in the output copy.
func compatTerminalFrame(frame, data []byte, kind gjson.Result, want string) []byte {
	rewriteData := kind.Str != want || frame == nil
	if frame == nil {
		frame = []byte("data:\n\n")
	}
	out := make([]byte, 0, max(len(frame), len(data))+32)
	var scan codexSSEScan
	wroteData := false
	for len(frame) > 0 {
		end, next := scan.scanLine(frame, true)
		line := bytes.TrimSpace(frame[:end])
		switch {
		case bytes.HasPrefix(line, []byte("event:")):
			out = append(out, "event: "...)
			out = append(out, want...)
			out = append(out, frame[end:next]...)
		case rewriteData && bytes.HasPrefix(line, []byte("data:")):
			if !wroteData {
				out = append(out, "data: "...)
				out = append(out, data[:kind.Index]...)
				out = append(out, '"')
				out = append(out, want...)
				out = append(out, '"')
				out = append(out, data[kind.Index+len(kind.Raw):]...)
				out = append(out, frame[end:next]...)
				wroteData = true
			}
		default:
			out = append(out, frame[:next]...)
		}
		frame = frame[next:]
	}
	return out
}
