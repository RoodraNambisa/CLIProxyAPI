// Package musecode implements the model catalog and fixed auxiliary operations
// used by the Muse Code client.
package musecode

import (
	"errors"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const Format = "muse-code"

const MaxBodySize = 16 << 20

var ErrBodyTooLarge = errors.New("muse code: body exceeds 16 MiB limit")

var allowedEndpoints = map[string]string{
	"/muse-code/config":       http.MethodGet,
	"/muse-code/search":       http.MethodPost,
	"/muse-code/browser_open": http.MethodPost,
}

var allowedRequestHeaders = []string{
	"Accept",
	"Content-Type",
	"Traceparent",
	"If-None-Match",
}

var allowedResponseHeaders = []string{
	"Content-Type",
	"Cache-Control",
	"Etag",
	"Last-Modified",
	"Retry-After",
}

func Method(path string) string { return allowedEndpoints[path] }

func SanitizeQuery(rawQuery string) string {
	if strings.TrimSpace(rawQuery) == "" {
		return ""
	}
	values, errParse := url.ParseQuery(rawQuery)
	if errParse != nil {
		return ""
	}
	for key := range values {
		switch strings.ToLower(key) {
		case "key", "auth_token", "access_token", "api_key", "api-key", "authorization":
			values.Del(key)
		}
	}
	return values.Encode()
}

func RequestHeaders(in http.Header) http.Header {
	out := make(http.Header)
	if in == nil {
		return out
	}
	for _, name := range allowedRequestHeaders {
		for _, value := range in.Values(name) {
			out.Add(name, value)
		}
	}
	for name, values := range in {
		canonical := http.CanonicalHeaderKey(name)
		if strings.HasPrefix(canonical, "X-Tbh-") || strings.HasPrefix(canonical, "X-Meta-Ai-") {
			for _, value := range values {
				out.Add(canonical, value)
			}
		}
	}
	return out
}

func WriteResponseHeaders(dst, src http.Header) {
	if dst == nil || src == nil {
		return
	}
	for _, name := range allowedResponseHeaders {
		for _, value := range src.Values(name) {
			dst.Add(name, value)
		}
	}
}

func ReadLimitedBody(body io.ReadCloser) ([]byte, error) {
	if body == nil || body == http.NoBody {
		return nil, nil
	}
	data, errRead := io.ReadAll(io.LimitReader(body, MaxBodySize+1))
	if errRead != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(errRead, &maxBytesErr) {
			return nil, ErrBodyTooLarge
		}
		return nil, errRead
	}
	if len(data) > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	return data, nil
}

func ShouldMarkCredentialFailure(status int) bool {
	if status >= http.StatusInternalServerError {
		return true
	}
	switch status {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusTooManyRequests:
		return true
	default:
		return false
	}
}

func ParseRetryAfterHeader(headers http.Header, now time.Time) *time.Duration {
	if headers == nil {
		return nil
	}
	raw := strings.TrimSpace(headers.Get("Retry-After"))
	if raw == "" {
		return nil
	}
	if seconds, errParse := strconv.ParseInt(raw, 10, 64); errParse == nil && seconds >= 0 {
		if seconds > int64(math.MaxInt64)/int64(time.Second) {
			delay := time.Duration(math.MaxInt64)
			return &delay
		}
		delay := time.Duration(seconds) * time.Second
		return &delay
	}
	if deadline, errParse := http.ParseTime(raw); errParse == nil {
		delay := deadline.Sub(now)
		if delay < 0 {
			delay = 0
		}
		return &delay
	}
	return nil
}
