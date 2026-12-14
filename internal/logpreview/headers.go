package logpreview

import (
	"net/http"
	"strings"
)

const (
	maxHeaderBytes = 16 << 10
	maxHeaderItems = 64
	maxHeaderValue = 2 << 10
)

// Headers accepts any casing and returns standard http.Header keys. Only
// explicitly allowed fields can carry values. Count repeated values separately.
func Headers(h http.Header) http.Header {
	out := make(http.Header)
	budget := headerBudget{}
	for name, values := range h {
		for _, value := range values {
			key, clean, ok := budget.take(name, value)
			if ok {
				out[key] = append(out[key], clean)
			}
			if budget.items >= maxHeaderItems || budget.examined >= maxFields {
				return out
			}
		}
	}
	return out
}

type headerBudget struct {
	bytes, items, examined int
}

func (b *headerBudget) take(name, value string) (string, string, bool) {
	b.examined++
	if b.items >= maxHeaderItems || b.examined > maxFields || len(name) > 128 {
		return "", "", false
	}
	name = strings.ToLower(name)
	switch name {
	case "authorization", "proxy-authorization", "cookie", "set-cookie", "x-api-key",
		"api-key", "x-goog-api-key", "x-auth-token", "sec-websocket-key", "sec-websocket-protocol":
		value = redacted
	default:
		if !allowedHeader(name) {
			return "", "", false
		}
		if len(value) > maxHeaderValue || strings.ContainsAny(value, "\r\n") {
			value = redacted
		} else {
			value = Text(value, maxHeaderValue)
		}
	}
	size := len(name) + len(value) + 4 // ": " and CRLF
	if b.bytes+size > maxHeaderBytes {
		return "", "", false
	}
	b.bytes += size
	b.items++
	return http.CanonicalHeaderKey(name), value, true
}

func allowedHeader(lower string) bool {
	switch lower {
	case "accept", "accept-encoding", "accept-language", "content-type", "content-length",
		"content-encoding", "content-language", "transfer-encoding", "user-agent",
		"cache-control", "date", "retry-after", "request-id", "x-request-id",
		"x-correlation-id", "openai-processing-ms", "openai-version", "anthropic-version",
		"x-ratelimit-limit-requests", "x-ratelimit-remaining-requests", "x-ratelimit-reset-requests",
		"x-ratelimit-limit-tokens", "x-ratelimit-remaining-tokens", "x-ratelimit-reset-tokens":
		return true
	}
	return false
}
