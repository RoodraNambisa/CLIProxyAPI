package logpreview

import (
	"bytes"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Text cleans diagnostic metadata before shortening it. It never returns a
// substring backed by a potentially much larger error message.
func Text(s string, maxBytes int) string {
	if maxBytes <= 0 || s == "" {
		return ""
	}
	w := workspace{left: unbounded}
	if len(s) > maxScalarBytes || !printable([]byte(s)) {
		s = redacted
	} else if clean := w.scrub([]byte(s), 0); clean != nil {
		s = string(clean)
	}
	if len(s) > maxBytes {
		s = s[:maxBytes]
		for len(s) > 0 && !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
	}
	return strings.Clone(s)
}

// A data URI and an SSE data line have the same prefix. Check the URI
// metadata before discarding the prefix to inspect an SSE payload.
func dataURI(b []byte) bool {
	if len(b) < 6 || !bytes.EqualFold(b[:5], []byte("data:")) {
		return false
	}
	head, _, ok := bytes.Cut(b[5:], []byte(","))
	return ok && !bytes.ContainsAny(head, " \t\r\n{[\"") &&
		(len(head) == 0 || bytes.ContainsAny(head, "/;"))
}

// Match bounded words and field names without allocating a string for every
// occurrence. Only callers with short, validated input use lowerToken.
type tokenBytes []byte

func (b tokenBytes) contains(s string) bool  { return bytes.Contains(b, []byte(s)) }
func (b tokenBytes) hasPrefix(s string) bool { return bytes.HasPrefix(b, []byte(s)) }
func (b tokenBytes) hasSuffix(s string) bool { return bytes.HasSuffix(b, []byte(s)) }

// ASCII maps to one byte and non-ASCII runes use at least two input bytes.
// A buffer twice the input length thus also covers Unicode case mappings.
func lowerToken(dst, src []byte) tokenBytes {
	for len(src) > 0 {
		c := src[0]
		if c >= utf8.RuneSelf {
			r, n := utf8.DecodeRune(src)
			dst = utf8.AppendRune(dst, unicode.ToLower(r))
			src = src[n:]
			continue
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
		src = src[1:]
	}
	return dst
}

func unsafeName(b []byte) bool {
	if !printable(b) || bytes.ContainsAny(b, "\r\n\t?@%=") || bytes.Contains(b, []byte("://")) {
		return true
	}
	// Credential values occasionally appear as map keys. They cannot be
	// replaced with a common marker without introducing ambiguous keys.
	var buf [256]byte
	return len(b) >= 128 || credentialPrefix(lowerToken(buf[:0], b)) ||
		bytes.ContainsAny(b, " :") && textHint(b) < len(b)
}

func credentialPrefix(s tokenBytes) bool {
	if len(s) < 3 {
		return false
	}
	switch string(s[:3]) {
	case "sk-", "sk_", "rk-", "rk_", "pk-", "pk_", "eyj", "hf_", "xox":
		return true
	}
	if len(s) >= 4 {
		switch string(s[:4]) {
		case "aiza", "akia", "gsk_", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "ya29":
			return true
		}
	}
	return (len(s) >= 16 && s.hasPrefix("asia")) || s.hasPrefix("github_pat_") || s.hasPrefix("glpat-") ||
		s.hasPrefix("sess-") || s.hasPrefix("-----")
}

func label(word tokenBytes, rest []byte) bool {
	switch string(word) {
	case "authorization", "proxy-authorization", "cookie", "set-cookie", "sec-websocket-protocol":
		return true
	case "basic", "digest", "negotiate", "bearer":
		return len(rest) > 0 && (rest[0] <= ' ' || rest[0] >= utf8.RuneSelf || rest[0] == ':' || rest[0] == '=' || rest[0] == '\\')
	case "openai-organization", "openai-project", "openai-insecure-api-key":
		return len(rest) > 0 && rest[0] == '.'
	case "auth", "proxy-auth", "proxy_auth", "proxyauth", "x-auth", "prompt-cache-key", "prompt_cache_key", "promptcachekey":
		return len(bytes.TrimSpace(rest)) > 0
	case "data":
		return len(rest) > 1 && rest[0] == ':' && rest[1] > ' '
	}
	if len(rest) == 0 {
		return false
	}
	// The marker can be quoted (JSON, shell, Python) or separated by space.
	after := bytes.TrimLeft(rest, " \t\r\n\"'\x60]")
	if len(after) == 0 {
		return false
	}
	if after[0] == ':' || after[0] == '=' {
		return classify(word) == hidden || string(word) == "token" || string(word) == "key"
	}
	return word.hasSuffix("token") || word.hasSuffix("password") ||
		word.hasSuffix("secret") || word.hasSuffix("credential") ||
		word.hasSuffix("signature") || word.hasSuffix("api-key") ||
		word.hasSuffix("api_key") || word.hasSuffix("apikey") || string(word) == "key" || string(word) == "passwd" || string(word) == "passphrase"
}

func wordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_'
}

// Free-form error messages have no reliable end delimiter for a quoted,
// folded or multi-word credential. Keep the diagnostic prefix only.
func textHint(b []byte) int {
	var lower [128]byte
	for i := 0; i < len(b); {
		start := i
		if wordByte(b[i]) {
			for i < len(b) && wordByte(b[i]) {
				c := b[i]
				if c >= 'A' && c <= 'Z' {
					c += 'a' - 'A'
				}
				lower[i-start] = c
				i++
				if i-start == len(lower) {
					return start
				}
			}
			word := tokenBytes(lower[:i-start])
			if credentialPrefix(word) || label(word, b[i:]) {
				return start
			}
			continue
		}
		switch b[i] {
		case '?':
			if i+1 < len(b) && b[i+1] > ' ' {
				return i
			}
		case '%':
			if i+2 < len(b) && hexDigit(b[i+1]) && hexDigit(b[i+2]) {
				return i
			}
		case '\\':
			if i+1 < len(b) && (b[i+1] == 'u' || b[i+1] == 'x' || b[i+1] == '"') {
				return i
			}
		case '@':
			j := i
			for j > 0 && b[j-1] > ' ' {
				j--
			}
			return j
		}
		i++
	}
	return len(b)
}

func hexDigit(c byte) bool {
	return c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F' || c >= '0' && c <= '9'
}

// Diagnostic prefixes such as "[project]" and "[<request UUID>]" are
// ordinary text. Keep checking the whole line for credential markers.
func bracketLabel(b []byte) bool {
	if len(b) < 3 || b[0] != '[' {
		return false
	}
	if b[len(b)-1] == ']' {
		return bytes.Equal(b, mask) || bytes.Equal(b, []byte("[DONE]")) || uuidText(b[1:len(b)-1])
	}
	for i := 1; i < len(b) && i <= 65; i++ {
		if b[i] == ']' {
			return i > 1 && b[i+1] <= ' '
		}
		if !wordByte(b[i]) {
			return false
		}
	}
	return false
}

func uuidText(b []byte) bool {
	if len(b) != 36 {
		return false
	}
	for i, c := range b {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !hexDigit(c) {
				return false
			}
		}
	}
	return true
}

// Include URL-safe, padded and line-wrapped base64 without decoding it.
func longRun(b []byte, escaped bool) int {
	n, start := 0, 0
	for i := 0; i < len(b); i++ {
		c := b[i]
		// Escaped input is always a validated JSON string. Inspect ASCII
		// escapes in place to avoid unquoting an entire binary field.
		if escaped && c == '\\' {
			i++
			switch b[i] {
			case '/':
				c = '/'
			case 'r', 'n':
				c = '\n'
			case 'u':
				if b[i+1] == '0' && b[i+2] == '0' {
					v, _ := strconv.ParseUint(string(b[i+3:i+5]), 16, 8)
					c = byte(v)
				}
				i += 4
			}
		}
		switch {
		case wordByte(c) || c == '+' || c == '/':
			n++
			if n >= 128 {
				return start
			}
		case n >= 32 && (c == '\n' || c == '\r'):
		default:
			start, n = i+1, 0
		}
	}
	return -1
}

// scrub returns nil for unchanged text, preserving its original JSON escapes.
// Decoded embedded documents go through the same checks as the outer document.
func (w *workspace) scrub(b []byte, embedded int) []byte {
	return w.scrubText(b, embedded, false)
}

// For the secondary SSE check only the presence of an edit matters.
func (w *workspace) scrubText(b []byte, embedded int, checkOnly bool) []byte {
	if len(b) == 0 || w.left < 0 {
		return nil
	}
	if len(b) > maxScalarBytes || !printable(b) {
		return mask
	}
	trim := bytes.TrimSpace(b)
	if looksJSON(trim) && !bracketLabel(trim) {
		nested := preview{src: b, workspace: w}
		if nested.json(embedded+1) != "" || nested.full {
			return mask
		}
		if len(nested.edits) == 0 {
			return nil
		}
		if checkOnly {
			return mask
		}
		return nested.render(nil, false)
	}

	at := len(b)
	if pos := longRun(b, false); pos >= 0 {
		at = pos
	}
	if pos := bytes.Index(b[:at], []byte("://")); pos >= 0 {
		// Userinfo precedes the host. Query and fragment names may themselves
		// contain secrets, so remove them together with all their values.
		if i := bytes.IndexAny(b[pos+3:at], "@?#"); i >= 0 {
			at = pos + 3 + i
			if b[at] == '@' {
				at = pos + 3
			}
		}
	}
	// Handle an object embedded after an error prefix using the JSON path,
	// including escaped field names and unknown headers. An unverified tail
	// is never sent back as plain text.
	if i := bytes.IndexByte(b[:at], '{'); i > 0 && bytes.HasPrefix(bytes.TrimSpace(b[i+1:]), []byte{'"'}) {
		if prefix := textHint(b[:i]); prefix == i {
			nested := preview{src: b[i:], workspace: w}
			if nested.json(embedded+1) != "" || nested.full {
				at = i
			} else if len(nested.edits) == 0 {
				return nil
			} else if checkOnly {
				return mask
			} else {
				return nested.render(b[:i], false)
			}
		} else {
			at = prefix
		}
	} else {
		at = textHint(b[:at])
	}
	if at == len(b) {
		return nil
	}
	if at == 0 || checkOnly {
		return mask
	}
	out := w.bytes(at + len(mask))
	if out == nil {
		return nil
	}
	copy(out, b[:at])
	copy(out[at:], mask)
	return out
}
