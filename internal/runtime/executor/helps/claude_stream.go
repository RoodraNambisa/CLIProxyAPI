package helps

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// MaxClaudeEventLineBytes is shared by the two readers of the Messages stream.
const MaxClaudeEventLineBytes = 50 << 20

// ObserveClaudeStreamEvent validates the event once and uses the same type
// for accounting and completion. SSE headers and comments carry no usage.
func (r *UsageReporter) ObserveClaudeStreamEvent(line []byte) (bool, error) {
	payload := jsonPayload(line)
	if len(payload) == 0 {
		return false, nil
	}
	if !gjson.ValidBytes(payload) {
		return false, JSONStreamProtocolError("claude", payload)
	}
	kind := gjson.GetBytes(payload, "type").String()
	if jsonStreamErrorFields(payload, strings.TrimSpace(kind)) {
		return false, JSONStreamProtocolError("claude", payload)
	}
	if r != nil {
		node := claudeEventUsage(payload, kind)
		if node.Exists() || kind == "message_start" || kind == "message_delta" || kind == "message_stop" {
			r.mu.Lock()
			if !r.published {
				r.claudeUsage.merge(payload, node, kind, &r.observedDetail, &r.observed)
				if kind == "message_stop" {
					r.recordClaudeStop(r.claudeUsage.stop)
				}
			}
			r.mu.Unlock()
		}
	}
	return kind == "message_stop", nil
}

// ReadClaudeMessageStream retains exactly the bytes required by buffered
// translators. Stop at message_stop even if the transport is still open.
func ReadClaudeMessageStream(body io.Reader, reporter *UsageReporter) ([]byte, error) {
	reader := bufio.NewReader(body)
	var data []byte
	lineStart := 0
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(data)-lineStart+len(fragment) > MaxClaudeEventLineBytes {
			return data, bufio.ErrTooLong
		}
		data = append(data, fragment...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil && err != io.EOF {
			return data, err
		}
		terminal, errEvent := reporter.ObserveClaudeStreamEvent(bytes.TrimSpace(data[lineStart:]))
		if errEvent != nil {
			return data, errEvent
		}
		if terminal {
			return data, nil
		}
		if err == io.EOF {
			return data, IncompleteStreamError("claude")
		}
		lineStart = len(data)
	}
}

// ClaudeEventReader accepts a complete Messages object from gateways that
// ignore stream=true. It returns the original JSON separately for diagnostics.
// A real SSE response must still terminate with an explicit message_stop.
func ClaudeEventReader(body io.Reader, contentType string) (events io.Reader, original []byte, err error) {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(contentType)), "text/event-stream") {
		return body, nil, nil
	}
	reader := bufio.NewReader(body)
	for {
		first, errPeek := reader.Peek(1)
		if errPeek != nil {
			return reader, nil, nil
		}
		switch first[0] {
		case ' ', '\t', '\r', '\n':
			_, _ = reader.Discard(1)
			continue
		case '{':
			raw, errRead := io.ReadAll(reader)
			if errRead != nil {
				return nil, raw, errRead
			}
			if IsJSONStreamProtocolError(raw) {
				return nil, raw, JSONStreamProtocolError("claude", raw)
			}
			if gjson.GetBytes(raw, "type").Str != "message" || !gjson.GetBytes(raw, "content").IsArray() || gjson.GetBytes(raw, "stop_reason").Str == "" {
				return nil, raw, IncompleteStreamError("claude")
			}
			return bytes.NewReader(ClaudeMessageEvents(raw)), raw, nil
		default:
			return reader, nil, nil
		}
	}
}

// The v6 Claude converters consume a sequence of events even for flat replies.
func ClaudeMessageEvents(raw []byte) []byte {
	var out bytes.Buffer
	emit := func(event map[string]any) {
		b, _ := json.Marshal(event)
		out.WriteString("data: ")
		out.Write(b)
		out.WriteString("\n\n")
	}
	root := gjson.ParseBytes(raw)
	message, _ := sjson.SetRawBytes(raw, "content", []byte("[]"))
	emit(map[string]any{"type": "message_start", "message": json.RawMessage(message)})
	for i, block := range root.Get("content").Array() {
		item := []byte(block.Raw)
		var delta map[string]any
		switch block.Get("type").String() {
		case "text":
			item, _ = sjson.SetBytes(item, "text", "")
			delta = map[string]any{"type": "text_delta", "text": block.Get("text").String()}
		case "thinking":
			item, _ = sjson.SetBytes(item, "thinking", "")
			delta = map[string]any{"type": "thinking_delta", "thinking": block.Get("thinking").String()}
		case "tool_use":
			item, _ = sjson.SetRawBytes(item, "input", []byte("{}"))
			delta = map[string]any{"type": "input_json_delta", "partial_json": block.Get("input").Raw}
		}
		emit(map[string]any{"type": "content_block_start", "index": i, "content_block": json.RawMessage(item)})
		if delta != nil {
			emit(map[string]any{"type": "content_block_delta", "index": i, "delta": delta})
		}
		emit(map[string]any{"type": "content_block_stop", "index": i})
	}
	delta := map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": root.Get("stop_reason").String()}}
	if usage := root.Get("usage"); usage.IsObject() {
		delta["usage"] = json.RawMessage(usage.Raw)
	}
	emit(delta)
	emit(map[string]any{"type": "message_stop"})
	return out.Bytes()
}
