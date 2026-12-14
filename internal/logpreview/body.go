// Package logpreview makes detached, redacted previews of complete application
// messages. Callers must signal missing bytes and keep only the returned preview.
package logpreview

import (
	"bytes"
	"mime"
	"net/http"
	"strings"
	"unicode/utf8"
)

const (
	redacted = "[REDACTED]"

	// Limit a single contiguous JSON document, never a capture or file.
	maxJSONBytes   = 32 << 20
	maxScalarBytes = 1 << 20
	maxEdits       = 32 << 10
	maxFields      = 4096
)

var mask = []byte(redacted)

// Body inspects a complete body, WS message or assembled SSE event/stream.
// A nonempty reason means the input must be omitted. Never display a raw fallback.
func Body(data []byte, contentType string, truncated bool) (clean []byte, reason string) {
	return previewBody(data, contentType, truncated, false, unbounded)
}

// OwnedBody is the compatibility entry point for callers without a worker budget.
func OwnedBody(data []byte, contentType string) (clean []byte, reason string) {
	return OwnedBodyBounded(data, contentType, 12<<20)
}

// OwnedBodyBounded takes exclusive ownership of a detached complete message.
// The caller reserves the input and final output (up to cap(data)+128 bytes)
// separately from scratchBytes. Only unchanged input may be returned in place.
// A workspace_limit result omits the entire message, including checked prefixes.
func OwnedBodyBounded(data []byte, contentType string, scratchBytes int64) ([]byte, string) {
	return previewBody(data, contentType, false, true, scratchBytes)
}

func previewBody(data []byte, contentType string, truncated, own bool, scratchBytes int64) (clean []byte, reason string) {
	if truncated {
		return nil, "truncated"
	}
	if len(data) == 0 {
		return nil, ""
	}
	w := workspace{left: scratchBytes}
	kind, ok := w.mediaType(contentType)
	if w.left < 0 {
		return nil, workspaceLimit
	}
	if !ok {
		return nil, "unsupported_type"
	}
	p := preview{src: data, workspace: &w}
	switch {
	case kind == "application/json", kind == "text/json", strings.HasPrefix(kind, "application/") && strings.HasSuffix(kind, "+json"),
		kind == "application/websocket", kind == "websocket", kind == "ws":
		reason = p.json(0)
	case kind == "application/x-www-form-urlencoded":
		reason = p.form()
	case kind == "", kind == "text/plain", kind == "text/event-stream":
		trim := bytes.TrimSpace(bytes.TrimPrefix(data, utf8BOM))
		switch {
		case !printable(data) || !strings.HasPrefix(http.DetectContentType(data), "text/plain"):
			return nil, "binary"
		case bytes.Equal(trim, []byte("[DONE]")):
		case looksJSON(trim) && !(kind == "text/plain" && bracketLabel(trim)):
			reason = p.json(0)
		case kind == "text/event-stream" || looksSSE(trim):
			reason = p.sse()
		case dataURI(trim):
			p.replace(0, len(data), mask)
		case len(data) > maxScalarBytes:
			return nil, "too_large"
		default:
			if replacement := w.scrub(data, 0); replacement != nil {
				p.replace(0, len(data), replacement)
			}
		}
	default:
		return nil, "unsupported_type"
	}
	if w.left < 0 {
		return nil, workspaceLimit
	}
	if reason != "" {
		return nil, reason
	}
	if p.full {
		return nil, "limit"
	}
	if own {
		if len(p.edits) == 0 && cap(data)-len(data) <= len(data) {
			return data, ""
		}
		// Do not expand many tiny credential placeholders past the worker's
		// pre-reserved output space.
		if p.delta-(cap(data)-len(data)) > 128 {
			return nil, workspaceLimit
		}
	}
	return p.render(nil, true), ""
}

func (w *workspace) mediaType(value string) (string, bool) {
	if len(value) > 2048 {
		return "", false
	}
	value = strings.TrimSpace(value)
	n := strings.Count(value, ";")
	if n == 0 {
		if strings.IndexFunc(value, func(r rune) bool { return r >= utf8.RuneSelf || r >= 'A' && r <= 'Z' }) >= 0 && !w.take(4*int64(len(value))) {
			return "", false
		}
		return strings.ToLower(value), true
	}
	// Allow for parameter maps, RFC 2231 continuations and case folding.
	if !w.take(int64(2048*n + 16*len(value))) {
		return "", false
	}
	kind, params, err := mime.ParseMediaType(value)
	switch strings.ToLower(params["charset"]) {
	case "", "utf-8", "utf8", "us-ascii":
		return kind, err == nil
	}
	return "", false
}

func looksJSON(b []byte) bool {
	return len(b) > 0 && (b[0] == '{' || b[0] == '[' || b[0] == '"')
}

func printable(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	for _, c := range b {
		if c < ' ' && c != '\r' && c != '\n' && c != '\t' || c == 0x7f {
			return false
		}
	}
	return true
}

// Store only replacements, in source order. Even a large skipped data URI
// costs one span. Allocate exactly the final size after all checks have passed.
type preview struct {
	*workspace
	src       []byte
	edits     []edit
	delta     int
	full      bool
	toolDelta bool // Event name supplied by the enclosing SSE frame.
}

type edit struct {
	start, end int
	*replacement
}

func (p *preview) roomForEdits(n int) bool {
	need := len(p.edits) + n
	if p.full || p.left < 0 || need > maxEdits {
		p.full = true
		return false
	}
	if need > cap(p.edits) {
		next := larger(p.workspace, p.edits, need, maxEdits)
		if next == nil {
			p.full = true
			return false
		}
		p.edits = next
	}
	return true
}

func (p *preview) replace(start, end int, value []byte) {
	p.addEdit(edit{start, end, p.replacement(value)})
}

func (p *preview) addEdit(e edit) {
	if e.replacement == nil || !p.roomForEdits(1) {
		return
	}
	p.delta += len(e.value) - (e.end - e.start)
	if p.delta > maxJSONBytes {
		p.full = true
		return
	}
	p.edits = p.edits[:len(p.edits)+1]
	p.edits[len(p.edits)-1] = e
}

// Only the outermost render can use the caller's output reservation. A
// diagnostic prefix and its embedded document share one exact-size buffer.
func (p *preview) render(prefix []byte, final bool) []byte {
	size := len(prefix) + len(p.src) + p.delta
	if !final && !p.take(int64(size)) {
		return nil
	}
	out := make([]byte, size)
	pos := copy(out, prefix)
	from := 0
	for _, e := range p.edits {
		pos += copy(out[pos:], p.src[from:e.start])
		pos += copy(out[pos:], e.value)
		from = e.end
	}
	copy(out[pos:], p.src[from:])
	return out
}

func (p *preview) form() string {
	for pos, count := 0, 0; pos < len(p.src); count++ {
		if count >= maxFields || p.full {
			return "limit"
		}
		part, _, _ := bytes.Cut(p.src[pos:], []byte("&"))
		key, value, found := bytes.Cut(part, []byte("="))
		if !found || len(key) == 0 || len(key) > maxKeyBytes || bytes.ContainsAny(part, ";\r\n") {
			return "invalid_form"
		}
		name := p.decodeForm(key)
		if name == nil || unsafeName(name) {
			return "invalid_form"
		}
		start := pos + len(key) + 1
		field := classify(name)
		if field == hidden || field == headers || len(value) >= maxScalarBytes {
			p.replace(start, start+len(value), mask)
		} else {
			b := p.decodeForm(value)
			if b == nil || !printable(b) {
				return "invalid_form"
			}
			if field == encodedJSON && !completeArgument(b) {
				p.replace(start, start+len(value), mask)
			} else if clean := p.scrub(b, 0); clean != nil {
				p.replace(start, start+len(value), p.encodeForm(clean))
			}
		}
		pos += len(part) + 1
	}
	return ""
}
