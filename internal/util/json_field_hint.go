package util

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"strings"
)

// JSONMayContainAnyField is a conservative hint for unescaped ASCII identifiers
// used as protocol field names. It neither validates JSON nor identifies the
// protocol scope of a key. Matches and escaped keys still require JSON parsing.
func JSONMayContainAnyField(body []byte, fields ...string) bool {
	// Non-container tails may be incomplete, so keep them on the parser path.
	// This is only a cheap boundary check, not JSON validation.
	tail := bytes.TrimSpace(body)
	if len(tail) > 0 && tail[len(tail)-1] != '}' && tail[len(tail)-1] != ']' {
		return true
	}
	checkedRoleContent := false
	for offset := 0; offset < len(body); {
		colon := jsonHintColon(body, offset)
		if colon < 0 {
			return false
		}
		offset = colon + 1
		end := colon - 1
		for end >= 0 && (body[end] == ' ' || body[end] == '\t' || body[end] == '\n' || body[end] == '\r') {
			end--
		}
		if end < 0 || body[end] != '"' {
			// Another colon cannot follow a key before the next quote.
			// Only jump over long runs, such as URLs or code in a value.
			if len(body)-offset >= 8 && jsonHintMask(binary.LittleEndian.Uint64(body[offset:]), '"') == 0 {
				offset += 8
				q := bytes.IndexByte(body[offset:], '"')
				if q < 0 {
					return false
				}
				offset += q + 1
			}
			continue
		}

		// An odd run escapes the quote. An even, non-empty run
		// belongs to the key and requires the parser.
		if end > 0 && body[end-1] == '\\' {
			i := end - 1
			for i > 0 && body[i-1] == '\\' {
				i--
			}
			if (end-i)%2 != 0 {
				continue
			}
			return true
		}
		start := jsonHintKeyStart(body[:end])
		if start < 0 || (start > 0 && body[start-1] == '\\') {
			return true
		}
		key := body[start+1 : end]

		// Only an exact match establishes both keys. The requested
		// fields stay constant for the duration of this call.
		if n := jsonHintContentPrefix(key, body[offset:]); n > 0 {
			if !checkedRoleContent {
				for _, field := range fields {
					if field == "role" || field == "content" {
						return true
					}
				}
				checkedRoleContent = true
			}
			offset += n
			continue
		}
		for _, field := range fields {
			if string(key) == field {
				return true
			}
		}
	}
	return false
}

// jsonHintColon checks up to four nearby words in dense objects.
// IndexByte handles long text and the final short block.
func jsonHintColon(body []byte, offset int) int {
	i := offset
	for ; i-offset < 32 && len(body)-i >= 8; i += 8 {
		if m := jsonHintMask(binary.LittleEndian.Uint64(body[i:]), ':'); m != 0 {
			return i + bits.TrailingZeros64(m)/8
		}
	}
	n := bytes.IndexByte(body[i:], ':')
	if n < 0 {
		return -1
	}
	return i + n
}

// jsonHintKeyStart returns the nearest opening quote, or -1 if the key
// contains a backslash or has no opening quote.
func jsonHintKeyStart(prefix []byte) int {
	for len(prefix) >= 8 {
		// Reverse the byte order so the closest delimiter is first.
		end := len(prefix)
		word := binary.BigEndian.Uint64(prefix[end-8:])
		if m := jsonHintMask(word, '"') | jsonHintMask(word, '\\'); m != 0 {
			i := end - 1 - bits.TrailingZeros64(m)/8
			if prefix[i] == '\\' {
				return -1
			}
			return i
		}
		prefix = prefix[:end-8]
	}
	for i := len(prefix) - 1; i >= 0; i-- {
		switch prefix[i] {
		case '"':
			return i
		case '\\':
			return -1
		}
	}
	return -1
}

// jsonHintMask returns zero if c is absent. XOR makes matching bytes
// zero, then subtraction sets the high bit of the first match, starting
// at the least significant byte. A borrow can mark later bytes too, so
// callers only use the lowest set bit or check for zero.
func jsonHintMask(word uint64, c byte) uint64 {
	const ones = 0x0101010101010101
	x := word ^ (ones * uint64(c))
	return (x - ones) &^ x & (ones * 0x80)
}

// jsonHintContentPrefix recognizes two common literal fragments after
// a role key. The content value itself must still be scanned.
func jsonHintContentPrefix(key, b []byte) int {
	if string(key) != "role" {
		return 0
	}
	const user = `"user","content":`
	const assistant = `"assistant","content":`
	if bytes.HasPrefix(b, []byte(user)) {
		return len(user)
	}
	if bytes.HasPrefix(b, []byte(assistant)) {
		return len(assistant)
	}
	return 0
}

// ContainsRequestToken is a literal search, including on incomplete JSON.
// The first underscore in protocol identifiers is usually rare in large text
// and image data. Skip spans without it, then compare the entire token. Fall
// back to the standard search for dense content or heavily escaped strings.
func ContainsRequestToken(body []byte, token string) bool {
	if len(body) >= 16<<10 && len(token) > 1 && len(token) <= 128 {
		anchor := max(0, strings.IndexByte(token, '_'))
		// Reserve at most one full candidate comparison per 128 bytes.
		for range len(body) / 128 {
			if len(body) < len(token) {
				return false
			}
			start := bytes.IndexByte(body[anchor:], token[anchor])
			if start < 0 {
				return false
			}
			if bytes.HasPrefix(body[start:], []byte(token)) {
				return true
			}
			body = body[start+1:]
		}
	}
	return bytes.Contains(body, []byte(token))
}
