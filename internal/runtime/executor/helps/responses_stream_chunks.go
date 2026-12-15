package helps

import (
	"bytes"
	"fmt"
	"unsafe"

	"github.com/tidwall/gjson"
)

// ResponsesStreamChunks joins split SSE lines and bare JSON messages. Complete
// messages are borrowed for the duration of the callback, without a frame copy.
type ResponsesStreamChunks struct {
	line, data []byte
	multiData  bool
}

const responsesFragmentLimit = 50 << 20

func (p *ResponsesStreamChunks) Feed(chunk []byte, consume func([]byte)) error {
	for len(chunk) > 0 {
		line, tail, delimited := bytes.Cut(chunk, []byte("\n"))
		chunk = tail
		if len(line) > responsesFragmentLimit-len(p.line)-len(p.data) {
			return fmt.Errorf("upstream Responses event exceeds %d bytes", responsesFragmentLimit)
		}
		if len(p.line) > 0 {
			p.line = append(p.line, line...)
			line = p.line
		}
		complete := p.consumeLine(line, delimited, consume)
		if complete {
			p.line = nil
		} else if len(p.line) == 0 {
			p.line = bytes.Clone(line)
		}
	}
	return nil
}

func (p *ResponsesStreamChunks) consumeLine(line []byte, delimited bool, consume func([]byte)) bool {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		if delimited {
			p.data = nil
		}
		return true
	}
	if trimmed[0] == ':' || bytes.HasPrefix(trimmed, []byte("event:")) || bytes.HasPrefix(trimmed, []byte("id:")) || bytes.HasPrefix(trimmed, []byte("retry:")) {
		return delimited || len(p.data) == 0
	}
	// Translators can emit a complete JSON object without an SSE delimiter.
	if !delimited && trimmed[len(trimmed)-1] != '}' && trimmed[len(trimmed)-1] != ']' {
		return false
	}
	body := trimmed
	dataField := bytes.HasPrefix(body, []byte("data:"))
	if dataField {
		body = bytes.TrimSpace(body[5:])
	} else if len(p.data) > 0 && p.multiData {
		return true
	}
	if len(body) == 0 || bytes.Equal(body, []byte("[DONE]")) {
		return true
	}
	if len(p.data) > 0 {
		body = append(append(p.data, '\n'), body...)
	} else if body[0] != '{' && body[0] != '[' {
		return true
	}
	if gjson.ValidBytes(body) {
		consume(body)
		p.data = nil
		return true
	}
	if delimited {
		if len(p.data) == 0 {
			body = bytes.Clone(body)
			p.multiData = dataField
		}
		p.data = body
	}
	return delimited
}

// ResponsesTerminalTracker records a successful terminal only after its complete
// envelope was received. A partial type, error or cancellation is not success.
type ResponsesTerminalTracker struct {
	chunks ResponsesStreamChunks
	Seen   bool
}

func (t *ResponsesTerminalTracker) Observe(chunk []byte) error {
	if t.Seen {
		return nil
	}
	return t.chunks.Feed(chunk, t.observeValidated)
}

// The native stream parser has already reconstructed and validated this event.
func (t *ResponsesTerminalTracker) observeValidated(payload []byte) {
	if t.Seen || (!bytes.Contains(payload, []byte("response.completed")) && !bytes.Contains(payload, []byte("response.incomplete")) && !bytes.Contains(payload, []byte("response.done")) && !bytes.Contains(payload, []byte(`\u`))) {
		return
	}
	kind := gjson.GetBytes(payload, "type").Str
	switch kind {
	case "response.completed", "response.incomplete", "response.done":
		response := gjson.Get(unsafe.String(unsafe.SliceData(payload), len(payload)), "response")
		if !response.IsObject() || CodexTerminalErrorNode(payload).Exists() || CodexTerminalHTTPStatus(payload) != 0 {
			return
		}
		switch response.Get("status").Str {
		case "", "completed", "incomplete":
			t.Seen = true
		}
	}
}
