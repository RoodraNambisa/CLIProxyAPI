package logpreview

import (
	"bytes"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// decode only sees complete strings from a validated, UTF-8 JSON document.
// Decoding escapes cannot increase their byte length. The result is borrowed
// until the next string in this document, never stored in a replacement.
func (j *jsonWalk) decode(raw []byte, escaped bool) []byte {
	src := raw[1 : len(raw)-1]
	if !escaped {
		return src
	}
	buf, ok := grow(j.workspace, j.decoded[j.embedded][:0], len(src), maxScalarBytes)
	if !ok {
		return nil
	}
	j.decoded[j.embedded] = buf
	dst := buf[:len(src)]
	n := 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c == '\\' {
			i++
			c = src[i]
			switch c {
			case 'b':
				c = '\b'
			case 'f':
				c = '\f'
			case 'n':
				c = '\n'
			case 'r':
				c = '\r'
			case 't':
				c = '\t'
			case 'u':
				r := codeUnit(src[i+1 : i+5])
				i += 4
				if utf16.IsSurrogate(r) {
					if i+6 >= len(src) || src[i+1] != '\\' || src[i+2] != 'u' {
						return nil
					}
					r = utf16.DecodeRune(r, codeUnit(src[i+3:i+7]))
					if r == utf8.RuneError {
						return nil
					}
					i += 6
				}
				n += utf8.EncodeRune(dst[n:], r)
				continue
			}
		}
		dst[n] = c
		n++
	}
	// Preserve the ambiguity check for literal replacement characters mixed
	// with surrogate escapes, as well as rejecting unpaired surrogates above.
	if bytes.ContainsRune(dst[:n], utf8.RuneError) && (bytes.Contains(raw, []byte("\\ud")) || bytes.Contains(raw, []byte("\\uD"))) {
		return nil
	}
	return dst[:n]
}

func codeUnit(hex []byte) rune {
	v, _ := strconv.ParseUint(string(hex), 16, 16)
	return rune(v)
}

// quote matches encoding/json's string and HTML escaping. Measure first so
// even heavily escaped replacements have just one charged backing array.
func (w *workspace) quote(src []byte) []byte {
	size := quoteJSON(nil, src)
	out := w.bytes(size)
	if out != nil {
		quoteJSON(out, src)
	}
	return out
}

func quoteJSON(dst, src []byte) int {
	const hex = "0123456789abcdef"
	n := 1
	if dst != nil {
		dst[0] = '"'
	}
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch {
		case c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t':
			if dst != nil {
				dst[n] = '\\'
				switch c {
				case '\b':
					c = 'b'
				case '\f':
					c = 'f'
				case '\n':
					c = 'n'
				case '\r':
					c = 'r'
				case '\t':
					c = 't'
				}
				dst[n+1] = c
			}
			n += 2
		case c < ' ' || c == '<' || c == '>' || c == '&':
			if dst != nil {
				copy(dst[n:], "\\u00")
				dst[n+4], dst[n+5] = hex[c>>4], hex[c&15]
			}
			n += 6
		case c == 0xe2 && i+2 < len(src) && src[i+1] == 0x80 && (src[i+2] == 0xa8 || src[i+2] == 0xa9):
			if dst != nil {
				copy(dst[n:], "\\u202")
				dst[n+5] = hex[src[i+2]&15]
			}
			i += 2
			n += 6
		default:
			if dst != nil {
				dst[n] = c
			}
			n++
		}
	}
	if dst != nil {
		dst[n] = '"'
	}
	return n + 1
}

// Work on form bytes directly. Converting through net/url strings would
// temporarily retain multiple full copies of a large encoded field.
func (w *workspace) decodeForm(src []byte) []byte {
	if !bytes.ContainsAny(src, "%+") {
		return src
	}
	dst := w.bytes(len(src))
	if dst == nil {
		return nil
	}
	n := 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch c {
		case '+':
			c = ' '
		case '%':
			if i+2 >= len(src) || !hexDigit(src[i+1]) || !hexDigit(src[i+2]) {
				return nil
			}
			v, _ := strconv.ParseUint(string(src[i+1:i+3]), 16, 8)
			c = byte(v)
			i += 2
		}
		dst[n] = c
		n++
	}
	return dst[:n]
}

func formUnreserved(c byte) bool {
	return wordByte(c) || c == '.' || c == '~'
}

func (w *workspace) encodeForm(src []byte) []byte {
	const hex = "0123456789ABCDEF"
	size := len(src)
	for _, c := range src {
		if c != ' ' && !formUnreserved(c) {
			size += 2
		}
	}
	dst := w.bytes(size)
	if dst == nil {
		return nil
	}
	n := 0
	for _, c := range src {
		switch {
		case c == ' ':
			dst[n] = '+'
		case formUnreserved(c):
			dst[n] = c
		default:
			dst[n], dst[n+1], dst[n+2] = '%', hex[c>>4], hex[c&15]
			n += 2
		}
		n++
	}
	return dst
}
