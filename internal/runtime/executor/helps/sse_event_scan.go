package helps

import (
	"bufio"
	"bytes"
	"encoding/json"
)

// NewCodexSSESplitter returns a split function for one scanner. Pass-through
// preserves line endings. Otherwise incomplete JSON data lines are joined.
func NewCodexSSESplitter(preserveEndings bool) bufio.SplitFunc {
	var s codexSSEScan
	return func(data []byte, atEOF bool) (int, []byte, error) {
		advance, token := s.split(data, atEOF, preserveEndings)
		if advance != 0 {
			s = codexSSEScan{}
		}
		return advance, token, nil
	}
}

// SplitSSEDataEvents preserves the stateless split API. Streaming callers
// should use NewCodexSSESplitter(false) to resume incomplete reads.
func SplitSSEDataEvents(data []byte, atEOF bool) (int, []byte, error) {
	return NewCodexSSESplitter(false)(data, atEOF)
}

// Scanner may move its buffer between reads. Only keep offsets and an
// owned copy of incomplete JSON. Do not advance until a token is ready,
// so Scanner's size limit still covers the whole pending event.
type codexSSEScan struct {
	scanned             int // bytes checked in the current line
	offset              int // start of the current line in the pending event
	firstEnd, firstNext int
	joined              []byte
}

func (s *codexSSEScan) split(data []byte, atEOF, preserveEndings bool) (int, []byte) {
	for {
		end, next := s.scanLine(data[s.offset:], atEOF)
		if next == 0 {
			if atEOF && s.offset > 0 {
				return s.firstNext, data[:s.firstEnd]
			}
			return 0, nil
		}
		if preserveEndings {
			return next, data[:next]
		}
		line := data[s.offset : s.offset+end]
		trimmed := bytes.TrimLeft(line, " \t")
		if !bytes.HasPrefix(trimmed, []byte("data:")) {
			if s.offset == 0 {
				return next, line
			}
			if len(trimmed) == 0 {
				// An unfinished event must not consume the next event.
				return s.firstNext, data[:s.firstEnd]
			}
			// Comments and other fields may separate data lines.
			s.offset += next
			continue
		}
		part := bytes.TrimSpace(trimmed[len("data:"):])
		if s.offset == 0 {
			if len(part) == 0 || (part[0] != '{' && part[0] != '[') ||
				bytes.Equal(part, []byte("[DONE]")) || json.Valid(part) {
				return next, line
			}
			s.firstEnd, s.firstNext = end, next
			s.joined = bytes.Clone(part)
			s.offset = next
			continue
		}
		s.joined = append(s.joined, '\n')
		s.joined = append(s.joined, part...)
		s.offset += next
		// Only an object or array can have started a continuation.
		if len(part) == 0 || (part[len(part)-1] != '}' && part[len(part)-1] != ']') || !json.Valid(s.joined) {
			continue
		}
		var compact bytes.Buffer
		compact.Grow(len("data: ") + len(s.joined))
		compact.WriteString("data: ")
		if json.Compact(&compact, s.joined) == nil {
			return s.offset, compact.Bytes()
		}
	}
}

func (s *codexSSEScan) scanLine(data []byte, atEOF bool) (end, next int) {
	i := bytes.IndexAny(data[s.scanned:], "\r\n")
	if i < 0 {
		if atEOF {
			s.scanned = 0
			return len(data), len(data)
		}
		s.scanned = len(data)
		return 0, 0
	}
	end = s.scanned + i
	next = end + 1
	if data[end] == '\r' {
		if next == len(data) && !atEOF {
			// Revisit just the CR to distinguish CR from a split CRLF.
			s.scanned = end
			return 0, 0
		}
		if next < len(data) && data[next] == '\n' {
			next++
		}
	}
	s.scanned = 0
	return end, next
}
