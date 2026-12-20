package common

import (
	"strings"
	"unicode/utf16"

	"github.com/tidwall/gjson"
)

func parseVertexJSONPath(rawPath string) ([]pathSegment, bool) {
	s := strings.TrimSpace(rawPath)
	if s == "" || s == "$" {
		return nil, true
	}
	if !strings.HasPrefix(s, "$") {
		return nil, false
	}
	s = s[1:]
	var segments []pathSegment
	i := 0
	for i < len(s) {
		if len(segments) >= maxVertexPartialArgsDepth {
			return nil, false
		}
		switch s[i] {
		case '.':
			i++
			if i >= len(s) {
				return nil, false
			}
			start := i
			for i < len(s) && s[i] != '.' && s[i] != '[' {
				if s[i] < 0x20 {
					return nil, false
				}
				i++
			}
			if i == start {
				return nil, false
			}
			segments = append(segments, pathSegment{
				kind: segmentObjectKey,
				key:  s[start:i],
			})
		case '[':
			i++
			if i >= len(s) {
				return nil, false
			}
			if s[i] == '\'' || s[i] == '"' {
				quote := s[i]
				i++
				var keyBuf strings.Builder
				closed := false
				for i < len(s) {
					ch := s[i]
					i++
					if ch == '\\' {
						if i >= len(s) {
							return nil, false
						}
						esc := s[i]
						i++
						switch esc {
						case '"', '\'', '\\', '/':
							keyBuf.WriteByte(esc)
						case 'n':
							keyBuf.WriteByte('\n')
						case 'r':
							keyBuf.WriteByte('\r')
						case 't':
							keyBuf.WriteByte('\t')
						case 'b':
							keyBuf.WriteByte('\b')
						case 'f':
							keyBuf.WriteByte('\f')
						case 'u':
							r1, okHex := parseHex4(s[i:])
							if !okHex {
								return nil, false
							}
							i += 4
							if r1 >= 0xd800 && r1 <= 0xdbff {
								if i+6 > len(s) || s[i] != '\\' || s[i+1] != 'u' {
									return nil, false
								}
								r2, okLow := parseHex4(s[i+2:])
								if !okLow || r2 < 0xdc00 || r2 > 0xdfff {
									return nil, false
								}
								i += 6
								keyBuf.WriteRune(utf16.DecodeRune(r1, r2))
							} else if r1 >= 0xdc00 && r1 <= 0xdfff {
								return nil, false
							} else {
								keyBuf.WriteRune(r1)
							}
						default:
							return nil, false
						}
						continue
					}
					if ch < 0x20 {
						return nil, false
					}
					if ch == quote {
						closed = true
						break
					}
					keyBuf.WriteByte(ch)
				}
				if !closed || i >= len(s) || s[i] != ']' {
					return nil, false
				}
				i++
				segments = append(segments, pathSegment{
					kind: segmentObjectKey,
					key:  keyBuf.String(),
				})
			} else {
				start := i
				idxVal := 0
				for i < len(s) && s[i] >= '0' && s[i] <= '9' {
					digit := int(s[i] - '0')
					if idxVal > (maxVertexPartialArgsArrayIndex-digit)/10 {
						return nil, false
					}
					idxVal = idxVal*10 + digit
					i++
				}
				if i == start || i >= len(s) || s[i] != ']' {
					return nil, false
				}
				i++
				segments = append(segments, pathSegment{
					kind:  segmentArrayIndex,
					index: idxVal,
				})
			}
		default:
			return nil, false
		}
	}
	return segments, true
}

// VertexStreamingToolCall tracks an in-progress Vertex streaming function call
// across SSE chunks for a single candidate or stream.
type VertexStreamingToolCall struct {
	RawName    string
	Name       string
	UpstreamID string
	ID         string
	Index      int
	Assembler  *VertexPartialArgsAssembler
}

// NewVertexStreamingToolCall creates a new active streaming tool call tracker.
func NewVertexStreamingToolCall(rawName, name, upstreamID, id string, index int) *VertexStreamingToolCall {
	return &VertexStreamingToolCall{
		RawName:    rawName,
		Name:       name,
		UpstreamID: upstreamID,
		ID:         id,
		Index:      index,
		Assembler:  NewVertexPartialArgsAssembler(),
	}
}

// CanContinueWith reports whether fc belongs to this in-progress streaming tool call.
func (c *VertexStreamingToolCall) CanContinueWith(fc gjson.Result) bool {
	if c == nil || c.Assembler == nil || !fc.Exists() || !fc.IsObject() {
		return false
	}
	if fc.Get("args").Exists() && !IsVertexStreamingFunctionCall(fc) {
		return false
	}
	fcID := strings.TrimSpace(fc.Get("id").String())
	if fcID != "" && c.UpstreamID != "" && fcID != c.UpstreamID {
		return false
	}
	rawName := strings.TrimSpace(fc.Get("name").String())
	if rawName == "" {
		return true
	}
	if rawName != c.RawName {
		return false
	}
	if fcID != "" && c.UpstreamID != "" && fcID == c.UpstreamID {
		return true
	}
	return c.Assembler.CanAcceptContinuation(fc)
}

// CanAcceptContinuation reports whether fc's partialArgs can continue the current
// in-progress argument tree without overwriting any already-completed leaf value.
func (a *VertexPartialArgsAssembler) CanAcceptContinuation(fc gjson.Result) bool {
	if a == nil || a.err != nil {
		return false
	}
	partialArgs := fc.Get("partialArgs")
	if !partialArgs.Exists() {
		partialArgs = fc.Get("partial_args")
	}
	if !partialArgs.Exists() {
		return true
	}
	if !partialArgs.IsArray() {
		return false
	}
	compatible := true
	partialArgs.ForEach(func(_, item gjson.Result) bool {
		if !item.IsObject() {
			compatible = false
			return false
		}
		hasPathField := item.Get("jsonPath").Exists() || item.Get("json_path").Exists()
		if !hasPathField {
			return true
		}
		rawPath := item.Get("jsonPath").String()
		if !item.Get("jsonPath").Exists() {
			rawPath = item.Get("json_path").String()
		}
		segments, okPath := parseVertexJSONPath(rawPath)
		if !okPath || len(segments) == 0 {
			return true
		}
		node := a.findNode(segments)
		if node == nil || node.kind == vertexNodeUnset {
			return true
		}
		innerWillContinue := item.Get("willContinue").Bool() || item.Get("will_continue").Bool()
		strRes := item.Get("stringValue")
		if !strRes.Exists() {
			strRes = item.Get("string_value")
		}
		numRes := item.Get("numberValue")
		if !numRes.Exists() {
			numRes = item.Get("number_value")
		}
		boolRes := item.Get("boolValue")
		if !boolRes.Exists() {
			boolRes = item.Get("bool_value")
		}
		nullRes := item.Get("nullValue")
		if !nullRes.Exists() {
			nullRes = item.Get("null_value")
		}
		hasString := strRes.Exists() && strRes.Type != gjson.Null
		hasNumber := numRes.Exists() && numRes.Type != gjson.Null
		hasBool := boolRes.Exists() && boolRes.Type != gjson.Null
		hasNull := nullRes.Exists() && !hasString && !hasNumber && !hasBool
		hasAnyValue := hasString || hasNumber || hasBool || hasNull
		if !hasAnyValue && !innerWillContinue {
			return true
		}
		if hasString || innerWillContinue {
			if node.kind != vertexNodeString || node.strClosed || !node.stringOpen {
				compatible = false
				return false
			}
			return true
		}
		compatible = false
		return false
	})
	return compatible
}
