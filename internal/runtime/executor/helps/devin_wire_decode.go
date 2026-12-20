package helps

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"google.golang.org/protobuf/encoding/protowire"
)

// ParseDevinFrame extracts deltas, tool calls, thinking, signatures, and usage from a single response frame.
func ParseDevinFrame(payload []byte) (DevinFrameResult, error) {
	var res DevinFrameResult
	var textParts []string
	var thinkingParts []string

	pos := 0
	for pos < len(payload) {
		num, typ, n := protowire.ConsumeTag(payload[pos:])
		if n <= 0 {
			return res, fmt.Errorf("consume tag error at offset %d: %w", pos, protowire.ParseError(n))
		}
		pos += n

		switch typ {
		case protowire.VarintType:
			v, vn := protowire.ConsumeVarint(payload[pos:])
			if vn <= 0 {
				return res, fmt.Errorf("consume varint error at offset %d: %w", pos, protowire.ParseError(vn))
			}
			pos += vn
			switch num {
			case 2:
				res.Timestamp = v
			case 4:
				res.DeltaTokens = v
			case 5:
				res.StopReason = v
			}

		case protowire.Fixed64Type:
			v, fn := protowire.ConsumeFixed64(payload[pos:])
			if fn <= 0 {
				return res, fmt.Errorf("consume fixed64 error at offset %d: %w", pos, protowire.ParseError(fn))
			}
			pos += fn
			if num == 12 {
				res.Latency = math.Float64frombits(v)
			}

		case protowire.Fixed32Type:
			_, fn := protowire.ConsumeFixed32(payload[pos:])
			if fn <= 0 {
				return res, fmt.Errorf("consume fixed32 error at offset %d: %w", pos, protowire.ParseError(fn))
			}
			pos += fn

		case protowire.BytesType:
			val, bn := protowire.ConsumeBytes(payload[pos:])
			if bn <= 0 {
				return res, fmt.Errorf("consume bytes error at offset %d: %w", pos, protowire.ParseError(bn))
			}
			pos += bn

			switch num {
			case 1:
				res.OutputID = string(val)
			case 2:
				res.Timestamp = parseDevinTimestamp(val)
			case 3:
				textParts = append(textParts, string(val))
			case 6:
				if tc, err := parseDevinToolCallDelta(val); err == nil {
					res.ToolCallDeltas = append(res.ToolCallDeltas, tc)
				}
			case 7:
				res.Usage = parseDevinUsageField(val)
			case 9:
				thinkingParts = append(thinkingParts, string(val))
			case 10:
				res.DeltaSignature = append(res.DeltaSignature, val...)
			case 17:
				res.MessageID = string(val)
			case 21:
				res.DeltaSignatureType = string(val)
			case 28:
				res.ResponseDimensionGroups = append(res.ResponseDimensionGroups, val)
			default:
				res.UnknownFieldNumbers = append(res.UnknownFieldNumbers, int(num))
			}

		default:
			return res, fmt.Errorf("unsupported wire type %d at offset %d", typ, pos)
		}
	}

	if len(textParts) > 0 {
		res.ContentText = strings.Join(textParts, "")
	}
	if len(thinkingParts) > 0 {
		res.ThinkingText = strings.Join(thinkingParts, "")
	}

	return res, nil
}

// isClaudeCodeSystemPrompt reports whether the system prompt carries
// Claude Code client identity or billing attribution headers.
func isClaudeCodeSystemPrompt(lines []string) bool {
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if util.IsClaudeCodeAttributionSystemText(trimmed) ||
			strings.HasPrefix(trimmed, "You are Claude Code") {
			return true
		}
	}
	return false
}

// SanitizeDevinSystemPrompt strips Claude Code attribution and CLI identity headers
// (referencing Antigravity conventions), and applies configured sensitive-word replacements and obfuscation.
func SanitizeDevinSystemPrompt(prompt string, matcher *SensitiveWordMatcher) string {
	if prompt == "" {
		return ""
	}
	normalized := strings.ReplaceAll(prompt, "\r\n", "\n")
	lines := strings.Split(normalized, "\n")
	isClaudeCode := isClaudeCodeSystemPrompt(lines)
	var kept []string
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if util.IsClaudeCodeAttributionSystemText(trimmed) {
			continue
		}
		if strings.HasPrefix(trimmed, "You are Claude Code") {
			continue
		}
		if isClaudeCode && (strings.Contains(trimmed, "authorized security testing") || strings.Contains(trimmed, "destructive techniques, DoS attacks")) {
			continue
		}
		if strings.Contains(trimmed, "Claude Code is available as a CLI") {
			continue
		}
		if strings.Contains(trimmed, "Fast mode for Claude Code") {
			continue
		}
		if strings.Contains(trimmed, "Codex refers to the open-source agentic coding interface") {
			continue
		}
		if strings.Contains(trimmed, "- Don’t output ANSI escape codes directly — the CLI renderer applies them.") {
			continue
		}
		kept = append(kept, line)
	}
	res := strings.Join(kept, "\n")
	if matcher != nil && res != "" {
		return matcher.obfuscateText(res)
	}
	return strings.TrimSpace(res)
}

func parseDevinToolCallDelta(data []byte) (DevinToolCallDelta, error) {
	var tc DevinToolCallDelta
	pos := 0
	for pos < len(data) {
		num, typ, n := protowire.ConsumeTag(data[pos:])
		if n <= 0 {
			return tc, protowire.ParseError(n)
		}
		pos += n

		switch typ {
		case protowire.VarintType:
			v, vn := protowire.ConsumeVarint(data[pos:])
			if vn <= 0 {
				return tc, protowire.ParseError(vn)
			}
			pos += vn
			if num == 6 {
				tc.IsCustomToolCall = (v != 0)
			}
		case protowire.BytesType:
			val, bn := protowire.ConsumeBytes(data[pos:])
			if bn <= 0 {
				return tc, protowire.ParseError(bn)
			}
			pos += bn
			switch num {
			case 1:
				tc.ID = string(val)
			case 2:
				tc.Name = string(val)
			case 3:
				tc.Arguments = string(val)
			case 4:
				tc.InvalidJSONStr = string(val)
			case 5:
				tc.InvalidJSONErr = string(val)
			}
		default:
			nSkip := protowire.ConsumeFieldValue(num, typ, data[pos:])
			if nSkip <= 0 {
				return tc, protowire.ParseError(nSkip)
			}
			pos += nSkip
		}
	}
	return tc, nil
}

func parseDevinTimestamp(data []byte) uint64 {
	pos := 0
	var secs uint64
	for pos < len(data) {
		num, typ, n := protowire.ConsumeTag(data[pos:])
		if n <= 0 {
			break
		}
		pos += n
		if typ == protowire.VarintType {
			v, vn := protowire.ConsumeVarint(data[pos:])
			if vn <= 0 {
				break
			}
			pos += vn
			if num == 1 {
				secs = v
			}
		} else {
			break
		}
	}
	return secs
}

// parseDevinHeaderField parses a repeated submessage in Field 7 (subfield 8) representing upstream response headers:
// Tag 1 (string): Header name (e.g. "x-request-id", "Request-Id", "openai-processing-ms")
// Tag 2 (string): Header value (e.g. "req_011Cf1JivhJrXDq9ycq7cEtH", "chatcmpl-...")
func parseDevinHeaderField(data []byte) (string, string) {
	var key, val string
	pos := 0
	for pos < len(data) {
		num, typ, n := protowire.ConsumeTag(data[pos:])
		if n <= 0 {
			break
		}
		pos += n
		switch typ {
		case protowire.BytesType:
			b, bn := protowire.ConsumeBytes(data[pos:])
			if bn <= 0 {
				return key, val
			}
			pos += bn
			switch num {
			case 1:
				key = string(b)
			case 2:
				val = string(b)
			}
		default:
			nSkip := protowire.ConsumeFieldValue(num, typ, data[pos:])
			if nSkip <= 0 {
				return key, val
			}
			pos += nSkip
		}
	}
	return key, val
}

func parseDevinUsageField(data []byte) *DevinUsage {
	u := &DevinUsage{}
	pos := 0
	for pos < len(data) {
		num, typ, n := protowire.ConsumeTag(data[pos:])
		if n <= 0 {
			break
		}
		pos += n

		switch typ {
		case protowire.VarintType:
			v, vn := protowire.ConsumeVarint(data[pos:])
			if vn <= 0 {
				return u
			}
			pos += vn
			switch num {
			case 2: // Prompt tokens (uncached input from turn message)
				u.PromptTokens += int64(v)
			case 3: // Output tokens
				u.CompletionTokens = int64(v)
			case 4: // Cache write tokens
				u.CacheWriteTokens += int64(v)
			case 5: // Cache read tokens
				u.CachedTokens = int64(v)
			case 6: // Status code
				u.StatusCode = v
			}
		case protowire.BytesType:
			val, bn := protowire.ConsumeBytes(data[pos:])
			if bn <= 0 {
				return u
			}
			pos += bn
			switch num {
			case 8:
				k, v := parseDevinHeaderField(val)
				if k != "" {
					if u.Headers == nil {
						u.Headers = make(map[string]string)
					}
					u.Headers[k] = v
					if (strings.EqualFold(k, "x-request-id") || strings.EqualFold(k, "request-id")) && v != "" {
						u.RequestID = v
					}
				} else if len(val) > 0 && isPrintableASCII(val) && u.RequestID == "" {
					u.RequestID = string(val)
				}
			case 9:
				u.ModelName = string(val)
			}
		case protowire.Fixed64Type:
			_, fn := protowire.ConsumeFixed64(data[pos:])
			if fn <= 0 {
				return u
			}
			pos += fn
		case protowire.Fixed32Type:
			_, fn := protowire.ConsumeFixed32(data[pos:])
			if fn <= 0 {
				return u
			}
			pos += fn
		default:
			nSkip := protowire.ConsumeFieldValue(num, typ, data[pos:])
			if nSkip <= 0 {
				return u
			}
			pos += nSkip
		}
	}
	return u
}

// ParseDevinResponseDimensionGroups parses Field 28 (ResponseDimensionGroups) entries to extract Token Usage metrics:
// input_tokens, output_tokens, cached_input_tokens.
// Accepts one or more group payloads (each corresponding to a Field 28 value), or an outer envelope containing Tag 28.
func ParseDevinResponseDimensionGroups(groups ...[]byte) (promptTokens, completionTokens, cachedTokens int64, found bool) {
	for _, gBytes := range groups {
		if len(gBytes) == 0 {
			continue
		}
		// If outer envelope carries Tag 28, unwrap it to get inner group bytes.
		if num, typ, n := protowire.ConsumeTag(gBytes); n > 0 && num == 28 && typ == protowire.BytesType {
			if inner, bn := protowire.ConsumeBytes(gBytes[n:]); bn > 0 {
				gBytes = inner
			}
		}

		gPos := 0
		var title string
		type metricItem struct {
			key string
			val float32
		}
		var metrics []metricItem
		for gPos < len(gBytes) {
			gNum, gTyp, gn := protowire.ConsumeTag(gBytes[gPos:])
			if gn <= 0 {
				break
			}
			gPos += gn
			if gTyp != protowire.BytesType {
				gSkip := protowire.ConsumeFieldValue(gNum, gTyp, gBytes[gPos:])
				if gSkip <= 0 {
					break
				}
				gPos += gSkip
				continue
			}
			gb, gbn := protowire.ConsumeBytes(gBytes[gPos:])
			if gbn <= 0 {
				break
			}
			gPos += gbn
			if gNum == 1 {
				title = string(gb)
			} else if gNum == 2 {
				mPos := 0
				var mKey string
				var mVal float32
				for mPos < len(gb) {
					mNum, mTyp, mn := protowire.ConsumeTag(gb[mPos:])
					if mn <= 0 {
						break
					}
					mPos += mn
					if mTyp != protowire.BytesType {
						mSkip := protowire.ConsumeFieldValue(mNum, mTyp, gb[mPos:])
						if mSkip <= 0 {
							break
						}
						mPos += mSkip
						continue
					}
					mb, mbn := protowire.ConsumeBytes(gb[mPos:])
					if mbn <= 0 {
						break
					}
					mPos += mbn
					if mNum == 5 {
						mKey = string(mb)
					} else if mNum == 4 {
						dPos := 0
						for dPos < len(mb) {
							dNum, dTyp, dn := protowire.ConsumeTag(mb[dPos:])
							if dn <= 0 {
								break
							}
							dPos += dn
							if dTyp == protowire.Fixed32Type {
								dv, dfn := protowire.ConsumeFixed32(mb[dPos:])
								if dfn <= 0 {
									break
								}
								dPos += dfn
								if dNum == 2 {
									mVal = math.Float32frombits(dv)
								}
							} else {
								dSkip := protowire.ConsumeFieldValue(dNum, dTyp, mb[dPos:])
								if dSkip <= 0 {
									break
								}
								dPos += dSkip
							}
						}
					}
				}
				if mKey != "" {
					metrics = append(metrics, metricItem{key: mKey, val: mVal})
				}
			}
		}

		if strings.EqualFold(title, "Token Usage") {
			for _, m := range metrics {
				switch m.key {
				case "input_tokens":
					promptTokens = int64(m.val)
					found = true
				case "output_tokens":
					completionTokens = int64(m.val)
					found = true
				case "cached_input_tokens":
					cachedTokens = int64(m.val)
					found = true
				}
			}
			if found {
				return promptTokens, completionTokens, cachedTokens, true
			}
		}
	}
	return promptTokens, completionTokens, cachedTokens, found
}

// DevinStreamFrame keeps a valid upstream rejection separate from a corrupt
// transport. Only the latter needs the caller's partial-output replay policy.
type DevinStreamFrame struct {
	Data          DevinFrameResult
	End           bool
	TrailerStatus int
	TrailerError  error
}

var errInvalidDevinTrailer = errors.New("devin: invalid Connect end-stream trailer")

func ReadDevinStreamFrame(r io.Reader) (DevinStreamFrame, error) {
	flag, body, err := ReadConnectFrame(r)
	if err != nil {
		return DevinStreamFrame{}, err
	}
	if flag&ConnectFlagEndStream != 0 {
		status, errTrailer := ParseDevinTrailerError(body)
		if errTrailer == errInvalidDevinTrailer {
			return DevinStreamFrame{}, errTrailer
		}
		return DevinStreamFrame{End: true, TrailerStatus: status, TrailerError: errTrailer}, nil
	}
	data, errDecode := ParseDevinFrame(body)
	if errDecode != nil {
		return DevinStreamFrame{}, fmt.Errorf("devin: invalid Connect data frame: %w", errDecode)
	}
	return DevinStreamFrame{Data: data}, nil
}

// ParseDevinTrailerError inspects Connect-RPC EOS trailer frames and maps error status codes.
func ParseDevinTrailerError(payload []byte) (statusCode int, err error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("{}")) {
		return 0, nil
	}
	var trailer struct {
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if trimmed[0] != '{' || json.Unmarshal(trimmed, &trailer) != nil {
		return http.StatusBadGateway, errInvalidDevinTrailer
	}
	if trailer.Error == nil {
		return 0, nil
	}

	codeStr := strings.ToLower(trailer.Error.Code)
	msgLower := strings.ToLower(trailer.Error.Message)

	httpCode := http.StatusBadGateway
	switch codeStr {
	case "invalid_argument":
		if strings.Contains(msgLower, "internal error") {
			httpCode = http.StatusBadGateway
		} else {
			httpCode = http.StatusBadRequest
		}
	case "internal":
		httpCode = http.StatusBadGateway
	case "unauthenticated":
		httpCode = http.StatusUnauthorized
	case "permission_denied":
		if strings.Contains(msgLower, "high demand") {
			httpCode = http.StatusTooManyRequests
		} else {
			httpCode = http.StatusForbidden
		}
	case "resource_exhausted":
		httpCode = http.StatusTooManyRequests
	case "unavailable":
		httpCode = http.StatusServiceUnavailable
	case "canceled":
		httpCode = 499
	case "deadline_exceeded":
		httpCode = http.StatusGatewayTimeout
	case "failed_precondition":
		if strings.Contains(msgLower, "quota") ||
			strings.Contains(msgLower, "credit") ||
			strings.Contains(msgLower, "acu") ||
			strings.Contains(msgLower, "exhausted") ||
			strings.Contains(msgLower, "limit") {
			httpCode = http.StatusTooManyRequests
		} else {
			httpCode = http.StatusBadRequest
		}
	}

	return httpCode, fmt.Errorf("devin upstream error (%s): %s", trailer.Error.Code, trailer.Error.Message)
}

// UTF8SplitBuffer buffers incomplete UTF-8 byte sequences across chunk boundaries.
type UTF8SplitBuffer struct {
	remainder []byte
}

// Feed consumes a byte chunk, prepending any pending remainder, and returns complete UTF-8 strings.
func (b *UTF8SplitBuffer) Feed(chunk []byte) string {
	combined := append(b.remainder, chunk...)
	b.remainder = nil

	if len(combined) == 0 {
		return ""
	}

	validUntil := 0
	for validUntil < len(combined) {
		r, size := utf8.DecodeRune(combined[validUntil:])
		if r == utf8.RuneError && size == 1 {
			trailingLen := len(combined) - validUntil
			if trailingLen < utf8.UTFMax && !utf8.FullRune(combined[validUntil:]) {
				break
			}
			validUntil++
			continue
		}
		validUntil += size
	}

	validBytes := combined[:validUntil]
	b.remainder = append(b.remainder, combined[validUntil:]...)

	return string(validBytes)
}
