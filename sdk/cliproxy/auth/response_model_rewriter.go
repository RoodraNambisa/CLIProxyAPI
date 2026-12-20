package auth

import (
	"bytes"
	"encoding/json"

	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var modelFieldPaths = []string{"model", "modelVersion", "response.model", "response.modelVersion", "message.model"}

const maxPendingBufSize = 1 << 20

func rewriteSSEPayloadLines(payload []byte, targetModel string) []byte {
	return rewriteSSEPayloadLinesWithOptions(payload, StreamRewriteOptions{RewriteModel: targetModel})
}

func rewriteSSEPayloadLinesWithOptions(payload []byte, options StreamRewriteOptions) []byte {
	if options.RewriteModel == "" && options.OnModel == nil || len(payload) == 0 {
		return payload
	}
	// Most deltas have no model or modelVersion. Escaped keys still need parsing.
	if !bytes.Contains(payload, []byte(`"model`)) && !bytes.Contains(payload, []byte(`\u`)) {
		return payload
	}
	var out []byte
	copied := 0
	for pos := 0; pos < len(payload); {
		// SSE joins data lines with LF. A continuation can be a valid JSON
		// object itself, but its model field belongs to the enclosing payload.
		var data []byte
		var first, end, after int
		multiline := false
		for pos < len(payload) {
			start := pos
			line, next := sseLineAt(payload, start)
			pos = next
			if len(line) == 0 {
				break
			}
			_, part, ok := extractSSEDataLine(line)
			if !ok {
				continue
			}
			if data == nil {
				end, after = start+len(line), next
				first = end - len(part)
				data = part
				continue
			}
			if !multiline {
				data = bytes.Clone(data)
				multiline = true
			}
			data = append(append(data, '\n'), part...)
		}
		if len(data) == 0 || (!options.StrictModelFields && !gjson.ValidBytes(data)) {
			continue
		}
		rewritten := rewriteModelWithOptions(data, options)
		if bytes.Equal(data, rewritten) {
			continue
		}
		if multiline {
			var compact bytes.Buffer
			if json.Compact(&compact, rewritten) != nil {
				continue
			}
			rewritten = compact.Bytes()
		}
		if out == nil {
			out = make([]byte, 0, len(payload)+len(rewritten)-len(data))
		}
		out = append(out, payload[copied:first]...)
		out = append(out, rewritten...)
		copied = end
		// Keep metadata and the original line endings around replaced fields.
		for at := after; multiline && at < pos; {
			line, next := sseLineAt(payload, at)
			if bytes.HasPrefix(line, []byte("data:")) {
				out = append(out, payload[copied:at]...)
				copied = next
			}
			at = next
		}
	}
	if out == nil {
		return payload
	}
	return append(out, payload[copied:]...)
}

func rewriteModelInResponse(data []byte, targetModel string) []byte {
	return rewriteModelWithOptions(data, StreamRewriteOptions{RewriteModel: targetModel})
}

func rewriteModelWithOptions(data []byte, options StreamRewriteOptions) []byte {
	targetModel := options.RewriteModel
	if targetModel == "" && options.OnModel == nil || len(data) == 0 {
		return data
	}
	if options.StrictModelFields {
		if !gjson.ValidBytes(data) {
			return data
		}
		root := gjson.ParseBytes(data)
		kind := root.Get("type").String()
		errorField := root.Get("error")
		if (errorField.Exists() && errorField.Type != gjson.Null) || root.Get("status").String() == "failed" || root.Get("response.status").String() == "failed" || kind == "error" || kind == "response.failed" {
			return data
		}
	}
	for _, path := range modelFieldPaths {
		value := gjson.GetBytes(data, path)
		if options.StrictModelFields && (value.Type != gjson.String || value.String() == "" || value.String() == targetModel) {
			continue
		}
		if targetModel == "" {
			if options.OnModel != nil && value.Type == gjson.String && value.String() != "" {
				options.OnModel(value.String())
			}
			continue
		}
		if value.Exists() {
			updated, err := sjson.SetBytes(data, path, targetModel)
			if err != nil {
				continue
			}
			data = updated
			if options.OnRewrite != nil && value.String() != targetModel {
				options.OnRewrite(value.String())
			}
			log.Debugf("response rewriter: rewrote model at path %s to %s", path, targetModel)
		}
	}
	return data
}

type StreamRewriteOptions struct {
	RewriteModel      string
	StrictModelFields bool
	OnRewrite         func(string)
	// OnModel observes forwarded model fields without changing payloads when RewriteModel is empty.
	OnModel func(string)
}

type StreamRewriter struct {
	options    StreamRewriteOptions
	pendingBuf []byte
	stripped   bool
}

func NewStreamRewriter(options StreamRewriteOptions) *StreamRewriter {
	return &StreamRewriter{options: options}
}

func (r *StreamRewriter) RewriteChunk(chunk []byte) []byte {
	if len(chunk) == 0 || (r.options.RewriteModel == "" && r.options.OnModel == nil) {
		return chunk
	}
	if len(r.pendingBuf) > 0 {
		// Line scanners may omit separators. Never insert one into a JSON fragment.
		if needsSSEMetadataBreak(r.pendingBuf, chunk) {
			r.pendingBuf = append(r.pendingBuf, '\n')
			r.stripped = true
		}
		r.pendingBuf = append(r.pendingBuf, chunk...)
		if len(r.pendingBuf) <= maxPendingBufSize && !bytes.ContainsAny(chunk, "}\r\n") {
			return nil
		}
		chunk = r.pendingBuf
	}
	trimmed := bytes.TrimSpace(chunk)
	if len(trimmed) > 0 && trimmed[0] == '{' && gjson.ValidBytes(trimmed) {
		r.pendingBuf = nil
		return rewriteModelWithOptions(trimmed, r.options)
	}

	chunk = normalizeGluedSSEEvents(chunk)
	end := 0
	for _, sep := range []string{"\n\n", "\r\n\r\n", "\r\r"} {
		if i := bytes.LastIndex(chunk, []byte(sep)); i >= 0 {
			end = max(end, i+len(sep))
			if end == len(chunk) {
				break
			}
		}
	}
	// Only an unfinished tail consumes the pending budget. A malformed but
	// delimited frame must reach the validator without swallowing the next one.
	tail := chunk[end:]
	complete := len(tail) > 0 && (len(tail) <= maxPendingBufSize || r.stripped) && completeSingleSSEDataJSON(tail)
	if !complete && len(tail) <= maxPendingBufSize && len(bytes.TrimSpace(tail)) > 0 {
		if end > 0 || r.pendingBuf == nil {
			r.pendingBuf = bytes.Clone(tail)
		}
		if end == 0 {
			return nil
		}
		chunk = chunk[:end]
	} else {
		r.pendingBuf = nil
		if r.stripped && end == 0 && complete && bytes.HasSuffix(bytes.TrimRight(tail, " \t"), []byte("}")) {
			// Restore the blank line too, so bootstrap can commit the event immediately.
			chunk = append(chunk, '\n', '\n')
		}
	}
	r.stripped = false
	return rewriteSSEPayloadLinesWithOptions(chunk, r.options)
}

func needsSSEMetadataBreak(pending, chunk []byte) bool {
	metadata := func(line []byte) bool {
		return bytes.HasPrefix(line, []byte("event:")) || bytes.HasPrefix(line, []byte("id:")) ||
			bytes.HasPrefix(line, []byte("retry:")) || bytes.HasPrefix(line, []byte(":"))
	}
	if !metadata(chunk) && !bytes.HasPrefix(chunk, []byte("data:")) {
		return false
	}
	return metadata(pending[bytes.LastIndexAny(pending, "\r\n")+1:])
}

func sseLineAt(chunk []byte, start int) ([]byte, int) {
	offset := bytes.IndexAny(chunk[start:], "\r\n")
	if offset < 0 {
		return chunk[start:], len(chunk)
	}
	end := start + offset
	next := end + 1
	if chunk[end] == '\r' && next < len(chunk) && chunk[next] == '\n' {
		next++
	}
	return chunk[start:end], next
}

// Only a single complete object can be emitted before the blank line.
func completeSingleSSEDataJSON(chunk []byte) bool {
	var data []byte
	for pos := 0; pos < len(chunk); {
		line, next := sseLineAt(chunk, pos)
		pos = next
		if _, part, ok := extractSSEDataLine(line); ok {
			if data != nil {
				return false
			}
			data = part
		}
	}
	data = bytes.TrimSpace(data)
	return len(data) > 0 && data[0] == '{' && gjson.ValidBytes(data)
}

func extractSSEDataLine(line []byte) (prefix []byte, jsonData []byte, ok bool) {
	if jsonData, found := bytes.CutPrefix(line, []byte("data: ")); found {
		return line[:len("data: ")], jsonData, true
	}
	if jsonData, found := bytes.CutPrefix(line, []byte("data:")); found {
		return line[:len("data:")], jsonData, true
	}
	return nil, nil, false
}

// Repair missing delimiters only after a complete first data field. A later
// field can be part of multiline JSON, including a nested object.
func normalizeGluedSSEEvents(chunk []byte) []byte {
	_, tail, found := bytes.Cut(chunk, []byte("data:"))
	if !found || (!bytes.Contains(tail, []byte("data:")) && !bytes.Contains(tail, []byte("event:"))) {
		return chunk
	}
	var out []byte
	var text string
	copied := 0
	seenData := false
	for pos := 0; pos < len(chunk); {
		line, next := sseLineAt(chunk, pos)
		end := pos + len(line)
		pos = next
		if len(line) == 0 {
			seenData = false
			continue
		}
		_, data, ok := extractSSEDataLine(line)
		if !ok || seenData {
			continue
		}
		seenData = true
		if len(data) == 0 || data[0] != '{' {
			continue
		}
		if !gjson.ValidBytes(data) {
			if !bytes.Contains(data, []byte("}data:")) && !bytes.Contains(data, []byte("}event:")) {
				continue
			}
			// Find the end of the first object without treating literal "}data:"
			// or "}event:" in text or tool arguments as a boundary.
			if text == "" {
				text = string(chunk)
			}
			size := 0
			gjson.ForEachLine(text[end-len(data):end], func(v gjson.Result) bool {
				size = len(v.Raw)
				return false
			})
			if size == 0 || size >= len(data) || !gjson.ValidBytes(data[:size]) {
				continue
			}
			end -= len(data) - size
			next = end
		}
		if bytes.HasPrefix(chunk[next:], []byte("event:")) {
			// SSE permits the event name after its data. With a real line
			// ending, require another data field before inferring a lost blank.
			if next != end && !hasFollowingSSEData(chunk[next:]) {
				continue
			}
		} else if !bytes.HasPrefix(chunk[next:], []byte("data:")) {
			continue
		}
		if out == nil {
			out = make([]byte, 0, len(chunk)+2)
		}
		out = append(out, chunk[copied:next]...)
		if end == next {
			out = append(out, '\n', '\n')
		} else {
			out = append(out, chunk[end:next]...)
		}
		copied, pos, seenData = next, next, false
	}
	if out == nil {
		return chunk
	}
	return append(out, chunk[copied:]...)
}

func hasFollowingSSEData(frame []byte) bool {
	for pos := 0; pos < len(frame); {
		line, next := sseLineAt(frame, pos)
		if len(line) == 0 {
			return false
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			return true
		}
		pos = next
	}
	return false
}

func (r *StreamRewriter) Finish() []byte {
	if r == nil || len(r.pendingBuf) == 0 {
		return nil
	}
	return r.RewriteChunk([]byte("\n\n"))
}
