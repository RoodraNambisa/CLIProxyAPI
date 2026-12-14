package logpreview

import (
	"bytes"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// Legacy handles only the section grammar of CPA request logs. It never
// opens files. A partial preview contains explicit gaps, never raw fallbacks.
// When truncated, the final section has no trustworthy end boundary.
func Legacy(data []byte, truncated bool) (clean []byte, reason string) {
	var w legacyWriter
	var heading []byte
	begin, sections := 0, 0
	for pos := 0; pos < len(data); {
		raw, next := line(data, pos)
		if bytes.HasPrefix(raw, []byte("===")) {
			if sections > 0 || pos != 0 {
				w.section(heading, data[begin:pos], false)
			}
			if sections >= maxFields {
				return nil, "limit"
			}
			sections++
			heading, begin = raw, next
		}
		pos = next
	}
	w.section(heading, data[begin:], truncated)
	switch {
	case truncated:
		reason = "truncated"
	case !w.recognized:
		reason = "invalid_legacy"
	case w.partial:
		reason = "partial"
	}
	return w.Bytes(), reason
}

type legacyWriter struct {
	bytes.Buffer
	requestType         string
	recognized, partial bool
}

func (w *legacyWriter) skip(reason string) {
	w.partial = true
	w.WriteString("[SKIPPED: " + reason + "]\n")
}

var sectionTitle = regexp.MustCompile(`^=== (REQUEST INFO|HEADERS|REQUEST BODY|API (?:REQUEST|RESPONSE)(?: [0-9]{1,6})?|API ERROR RESPONSE|RESPONSE|(?:API )?WEBSOCKET TIMELINE) ===$`)

func (w *legacyWriter) section(heading, data []byte, truncated bool) {
	if len(heading) > 64 || !sectionTitle.Match(heading) {
		if truncated {
			w.skip("truncated")
		} else if len(heading) != 0 || len(bytes.TrimSpace(data)) > 0 {
			w.skip("unknown_section")
		}
		return
	}
	w.recognized = true
	w.Write(heading)
	w.WriteByte('\n')
	if truncated {
		w.skip("truncated")
		return
	}
	title := string(heading[4 : len(heading)-4])
	switch title {
	case "HEADERS":
		w.requestType = w.envelope(data, title)
	case "REQUEST BODY":
		w.body(data, w.requestType)
	case "WEBSOCKET TIMELINE", "API WEBSOCKET TIMELINE":
		w.timeline(data)
	case "API ERROR RESPONSE":
		first, rest := line(data, 0)
		if bytes.HasPrefix(first, []byte("HTTP Status:")) && w.metadata(first) {
			w.diagnostic(data[rest:])
		} else {
			w.skip("unverified")
		}
	default:
		w.envelope(data, title)
	}
	w.WriteByte('\n')
}

// CPA writes labelled Headers/Body blocks upstream, but a blank line
// separates the final response headers from its unlabelled body.
func (w *legacyWriter) envelope(data []byte, title string) string {
	var budget headerBudget
	var contentType string
	inHeaders := title == "HEADERS" || title == "RESPONSE"
	api := strings.HasPrefix(title, "API ")
	for pos, count := 0, 0; pos < len(data); count++ {
		if count >= maxFields {
			w.skip("limit")
			return "invalid"
		}
		raw, next := line(data, pos)
		if len(raw) == 0 {
			if title == "RESPONSE" {
				w.body(data[next:], contentType)
				return contentType
			}
			if api {
				inHeaders = false
			}
		} else if api && bytes.Equal(raw, []byte("Headers:")) {
			inHeaders = true
			w.WriteString("Headers:\n")
		} else if api && bytes.Equal(raw, []byte("Body:")) {
			w.WriteString("Body:\n")
			if strings.HasPrefix(title, "API RESPONSE") {
				w.upstreamBody(data[next:], contentType)
			} else {
				w.body(data[next:], contentType)
			}
			return contentType
		} else if strings.HasPrefix(title, "API REQUEST") && bytes.Equal(raw, []byte("<missing>")) {
			w.skip("missing")
		} else if api && !inHeaders && (looksJSON(bytes.TrimSpace(raw)) || looksSSE(raw)) {
			w.body(data[pos:], contentType)
			return contentType
		} else if inHeaders && !(title == "RESPONSE" && pos == 0 && bytes.HasPrefix(raw, []byte("Status:"))) {
			name, value, ok := bytes.Cut(raw, []byte(":"))
			if bytes.Equal(raw, []byte("<none>")) {
				pos = next
				continue
			}
			if !ok || len(name) > 128 || len(value) > maxHeaderValue+1 {
				w.skip("invalid_header")
				if bytes.EqualFold(name, []byte("Content-Type")) {
					contentType = "invalid"
				}
			} else {
				key, val := string(name), string(bytes.TrimSpace(value))
				if strings.EqualFold(key, "Content-Type") {
					if contentType != "" && contentType != val {
						contentType = "invalid"
					} else {
						contentType = val
					}
				}
				if k, v, keep := budget.take(key, val); keep {
					w.WriteString(k + ": " + v + "\n")
				}
			}
		} else if (!api && bytes.HasPrefix(raw, []byte("Error:"))) || !w.metadata(raw) {
			w.skip("unverified")
		}
		pos = next
	}
	return contentType
}

// RecordAPIResponseError may append an Error line after the last logged
// chunk. Only accept the boundary after a self-contained JSON or SSE body.
func (w *legacyWriter) upstreamBody(data []byte, kind string) {
	if body, detail, ok := bytes.Cut(data, []byte("\nError: ")); ok {
		trim := bytes.TrimSpace(body)
		if looksJSON(trim) || looksSSE(trim) {
			if w.body(body, kind) {
				w.WriteString("Error: ")
				w.diagnostic(detail)
			}
			return
		}
	}
	w.body(data, kind)
}

var releasedBody = regexp.MustCompile(`^<request body (?:log )?released(?: after (?:[0-9]+s|stream established))?; original size [0-9]+ bytes>$`)

func (w *legacyWriter) body(data []byte, kind string) bool {
	data = bytes.Trim(data, "\r\n")
	b := bytes.TrimSpace(data)
	if len(b) == 0 || bytes.Equal(b, []byte("<empty>")) {
		return true
	}
	switch {
	case b[0] == '<' && len(b) <= 160 && releasedBody.Match(b):
		w.skip("released")
		return false
	case bytes.HasPrefix(b, []byte("[REQUEST LOG GAP:")) || bytes.Contains(data, []byte("\n[REQUEST LOG GAP:")):
		w.skip("truncated")
		return false
	case bytes.HasPrefix(b, []byte("[DECOMPRESSION ERROR:")) || bytes.Contains(data, []byte("\n[DECOMPRESSION ERROR:")):
		w.skip("unverified")
		return false
	}
	if kind == "" && !looksJSON(b) && !looksSSE(b) {
		w.skip("unverified")
		return false
	}
	clean, reason := Body(data, kind, false)
	if reason == "media" && looksSSE(b) {
		w.mixedSSE(data)
		return true
	}
	if reason != "" {
		w.skip(reason)
		return false
	}
	w.Write(clean)
	w.WriteByte('\n')
	return true
}

// Capture processes one event at a time, but files can combine text and
// audio in a single section. Retry only a known media omission and only at
// blank-line boundaries. Never attempt to recover a dropped file chunk.
func (w *legacyWriter) mixedSSE(data []byte) {
	for start, pos, count := 0, 0, 0; pos < len(data); count++ {
		if count >= maxValues {
			w.skip("limit")
			return
		}
		raw, next := line(data, pos)
		pos = next
		if len(raw) > 0 && pos < len(data) {
			continue
		}
		block := data[start:pos]
		start = pos
		if len(bytes.TrimSpace(block)) == 0 {
			continue
		}
		if !looksSSE(block) {
			w.skip("invalid_sse")
			continue
		}
		clean, reason := Body(block, "text/event-stream", false)
		if reason != "" {
			w.skip(reason)
			continue
		}
		w.Write(clean)
	}
	w.WriteByte('\n')
}

func (w *legacyWriter) diagnostic(data []byte) {
	data = bytes.TrimSpace(data)
	if len(data) > maxHeaderBytes || !printable(data) {
		w.skip("unverified")
		return
	}
	if looksJSON(data) && !bracketLabel(data) {
		w.body(data, "application/json")
		return
	}
	w.WriteString(Text(string(data), maxHeaderBytes))
	w.WriteByte('\n')
}

var version = regexp.MustCompile(`^(?:dev|unknown|[vV]?[0-9]+(?:\.[0-9]+){1,3}(?:[-.][0-9a-zA-Z]+){0,4})$`)

func (w *legacyWriter) metadata(raw []byte) bool {
	if len(raw) > maxHeaderValue || !printable(raw) {
		return false
	}
	name, value, ok := strings.Cut(string(raw), ":")
	if !ok {
		return false
	}
	value = strings.TrimSpace(value)
	switch name {
	case "Version":
		if !version.MatchString(value) {
			return false
		}
	case "URL", "Upstream URL":
		if name == "Upstream URL" && value == "<unknown>" {
			break
		}
		u, err := url.Parse(value)
		if err != nil || u.Opaque != "" || u.Scheme != "" && u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "ws" && u.Scheme != "wss" ||
			u.Host == "" && !strings.HasPrefix(u.Path, "/") {
			return false
		}
		u.User, u.RawQuery, u.Fragment, u.ForceQuery = nil, "", "", false
		value = Text(u.String(), maxHeaderValue)
	case "Status", "HTTP Status":
		if len(value) != 3 || strings.Trim(value, "0123456789") != "" {
			return false
		}
	case "Timestamp":
		if _, err := time.Parse(time.RFC3339Nano, value); err != nil {
			return false
		}
	case "Method", "HTTP Method":
		switch value {
		case "GET", "POST", "PUT", "PATCH", "HEAD", "OPTIONS", "DELETE":
		default:
			return false
		}
	case "Downstream Transport", "Upstream Transport":
		if value != "http" && value != "websocket" && value != "websocket+http" {
			return false
		}
	case "Stage":
		switch value {
		case "dial", "dial_retry", "send", "send_retry", "read", "unexpected_binary", "upstream_error", "upstream_response_error":
		default:
			return false
		}
	case "Auth Index":
		if len(value) != 16 || strings.Trim(value, "abcdef0123456789ABCDEF") != "" {
			return false
		}
	case "Auth":
		value = redacted
	case "Error":
		value = Text(value, maxHeaderValue)
	default:
		return false
	}
	w.WriteString(name + ": " + value + "\n")
	return true
}

func (w *legacyWriter) timeline(data []byte) {
	for count := 0; len(data) > 0; count++ {
		if count >= maxFields {
			w.skip("limit")
			return
		}
		block := data
		if i := bytes.Index(data, []byte("\nTimestamp: ")); i >= 0 {
			block = data[:i+1]
		}
		data = data[len(block):]
		stamp, pos := line(block, 0)
		event, pos := line(block, pos)
		if !bytes.HasPrefix(stamp, []byte("Timestamp: ")) || !w.metadata(stamp) || len(event) > 64 {
			w.skip("unverified")
			continue
		}
		payload := block[pos:]
		switch string(event) {
		case "Event: websocket.request", "Event: websocket.response", "Event: api.websocket.response":
			w.Write(event)
			w.WriteByte('\n')
			w.body(payload, "application/json")
		case "Event: api.websocket.request", "Event: api.websocket.handshake", "Event: api.websocket.error":
			w.Write(event)
			w.WriteByte('\n')
			w.envelope(payload, "API WEBSOCKET")
		case "Event: websocket.disconnect":
			w.Write(event)
			w.WriteByte('\n')
			w.diagnostic(payload)
		default:
			w.skip("unknown_event")
		}
	}
}
