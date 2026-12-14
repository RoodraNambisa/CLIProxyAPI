package logpreview

import "bytes"

var utf8BOM = []byte{0xef, 0xbb, 0xbf}

func looksSSE(b []byte) bool {
	b = bytes.TrimPrefix(b, utf8BOM)
	return bytes.HasPrefix(b, []byte("data:")) || bytes.HasPrefix(b, []byte("event:")) ||
		bytes.HasPrefix(b, []byte("id:")) || bytes.HasPrefix(b, []byte("retry:")) || bytes.HasPrefix(b, []byte(":"))
}

// line returns the text without its terminator and the next byte offset.
// SSE permits CR, LF and CRLF.
func line(src []byte, pos int) ([]byte, int) {
	i := bytes.IndexAny(src[pos:], "\r\n")
	if i < 0 {
		return src[pos:], len(src)
	}
	end := pos + i
	next := end + 1
	if src[end] == '\r' && next < len(src) && src[next] == '\n' {
		next++
	}
	return src[pos:end], next
}

type sseLine struct {
	start, end  int
	data        bool
	replacement *replacement
}

func (p *preview) sse() string {
	var lines []sseLine
	var joined, payload, first []byte
	var reusable []edit
	var dataLines, size int
	var uri, toolDelta bool
	// SSE ignores one leading UTF-8 BOM. Leave it intact in the source.
	pos := len(p.src) - len(bytes.TrimPrefix(p.src, utf8BOM))
	for count := 0; pos < len(p.src); count++ {
		if count >= maxValues || len(lines) >= maxFields || p.full || p.left < 0 {
			return "limit"
		}
		raw, next := line(p.src, pos)
		end := pos + len(raw)
		pos = next
		if len(raw) > 0 {
			key, value, _ := bytes.Cut(raw, []byte(":"))
			if len(value) > 0 && value[0] == ' ' {
				value = value[1:]
			}
			l := sseLine{start: end - len(value), end: end}
			switch string(key) {
			case "data":
				l.data = true
				uri = uri || dataURI(raw)
				if dataLines == 0 {
					payload = value
				} else {
					size++
				}
				dataLines++
				size += len(value)
				if len(first) == 0 {
					first = bytes.TrimSpace(value)
				}
			case "event":
				if mediaEvent(value) {
					return "media"
				}
				toolDelta = toolDelta || isToolDelta(value)
				if clean := p.scrub(value, 0); clean != nil {
					l.replacement = p.replacement(clean)
				}
			case "retry", "id":
				if len(value) >= 128 || len(bytes.Trim(value, "0123456789")) > 0 {
					l.replacement = maskValue
				}
			case "":
				switch string(value) {
				case "", "ping", "keep-alive", "heartbeat":
				default:
					l.replacement = maskValue
				}
			default:
				return "invalid_sse"
			}
			var ok bool
			lines, ok = grow(p.workspace, lines, len(lines)+1, maxFields)
			if !ok {
				return workspaceLimit
			}
			lines = append(lines, l)
		}
		if len(raw) != 0 && pos < len(p.src) {
			continue
		}
		// Size the logical event before joining its data lines. An oversized
		// plain scalar or data URI never needs a second copy of the payload.
		omit := uri || size > maxScalarBytes && !looksJSON(first)
		if dataLines > 1 && !omit {
			if size > maxJSONBytes {
				return "too_large"
			}
			var ok bool
			joined, ok = grow(p.workspace, joined[:0], size+1, maxJSONBytes+1)
			if !ok {
				return workspaceLimit
			}
			for _, l := range lines {
				if l.data {
					joined = append(joined, p.src[l.start:l.end]...)
					joined = append(joined, '\n')
				}
			}
			payload = joined[:size]
		}
		var clean []byte
		var direct []edit
		trim := bytes.TrimSpace(payload)
		switch {
		case omit:
			clean = mask
		case len(trim) == 0, bytes.Equal(trim, []byte("[DONE]")):
		case toolDelta && trim[0] != '{':
			clean = mask
		case looksJSON(trim):
			event := preview{src: payload, workspace: p.workspace, edits: reusable[:0], toolDelta: toolDelta}
			if reason := event.json(0); reason != "" {
				return reason
			}
			if event.full {
				return "limit"
			}
			reusable = event.edits
			if dataLines == 1 {
				// The payload is a view of src. Translate spans instead of
				// rendering and retaining a second copy of every edited event.
				direct = event.edits
			} else if len(event.edits) > 0 {
				clean = event.render(nil, false)
			}
		default:
			clean = p.scrub(payload, 0)
			// Some emitters split a label across data lines. Check the
			// concatenation too, without exposing either half on a match.
			if dataLines > 1 && len(payload) <= maxScalarBytes {
				// Only the private join buffer is mutable. scrub returns
				// detached replacements and no longer needs the line breaks.
				flat := joined[:0]
				for _, c := range payload {
					if c != '\n' {
						flat = append(flat, c)
					}
				}
				if p.scrubText(flat, 0, true) != nil {
					clean = mask
				}
			}
		}
		if p.left < 0 {
			return workspaceLimit
		}
		// The frame already tells us how many data lines will be rewritten.
		// Reserve them together instead of growing once per power of two.
		if clean != nil && dataLines > 1 && len(p.edits)+dataLines <= maxEdits && !p.roomForEdits(dataLines) {
			return "limit"
		}
		for _, l := range lines {
			if l.data && len(direct) > 0 {
				for _, e := range direct {
					p.addEdit(edit{l.start + e.start, l.start + e.end, e.replacement})
				}
			} else if l.data && clean != nil {
				if l.start == l.end && bytes.Equal(clean, mask) {
					// An empty field can be written as just "data" without
					// a colon. Insert the mask at the first nonempty value.
					continue
				}
				value, rest, _ := bytes.Cut(clean, []byte("\n"))
				p.replace(l.start, l.end, value)
				// A redacted subtree may occupy fewer lines than the input.
				if rest == nil {
					rest = []byte{}
				}
				clean = rest
			} else if l.replacement != nil {
				p.addEdit(edit{l.start, l.end, l.replacement})
			}
		}
		lines = lines[:0]
		payload, first = nil, nil
		dataLines, size = 0, 0
		uri, toolDelta = false, false
	}
	return ""
}
