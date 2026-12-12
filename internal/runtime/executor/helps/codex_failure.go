package helps

import (
	"bytes"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

// CodexLimit distinguishes credential exhaustion from model quota and admission pressure.
type CodexLimit uint8

const (
	CodexNoLimit CodexLimit = iota
	CodexModelQuota
	CodexAccountQuota
	CodexTransientCapacity
)

func codexFailureNode(root gjson.Result) gjson.Result {
	for _, path := range []string{"response.error", "body.error", "error"} {
		if node := root.Get(path); node.Exists() && node.Type != gjson.Null {
			return node
		}
	}
	return root
}

func classifyCodexLimit(node gjson.Result) CodexLimit {
	code := strings.ToLower(strings.TrimSpace(node.Get("code").Str))
	kind := strings.ToLower(strings.TrimSpace(node.Get("type").Str))
	switch code {
	case "subscription_sharing_usage_limit_exceeded", "credit_balance_exhausted", "insufficient_quota":
		return CodexAccountQuota
	}
	if kind == "insufficient_quota" {
		return CodexAccountQuota
	}
	if code == "usage_limit_reached" || kind == "usage_limit_reached" {
		return CodexModelQuota
	}
	switch code {
	case "turn_rate_limit_exceeded", "model_at_capacity", "model_is_at_capacity":
		return CodexTransientCapacity
	case "":
		message := strings.ToLower(node.Get("message").Str)
		if strings.Contains(message, "model is at capacity") || kind == "rate_limit_error" && strings.Contains(message, "at capacity") {
			return CodexTransientCapacity
		}
	}
	return CodexNoLimit
}

// ClassifyCodexLimit ignores quoted request metadata and unrelated nested errors.
func ClassifyCodexLimit(body []byte) CodexLimit {
	if !gjson.ValidBytes(body) {
		// Keep the historical plain-text model capacity response.
		if text := bytes.TrimSpace(body); len(text) > 0 && text[0] != '{' && text[0] != '[' && strings.Contains(strings.ToLower(string(text)), "model is at capacity") {
			return CodexTransientCapacity
		}
		return CodexNoLimit
	}
	return classifyCodexLimit(codexFailureNode(gjson.ParseBytes(body)))
}

// CodexRetryAfter gives a quota reset precedence over a generic transport hint.
// Only retry information is extracted from nested headers. Never forward arbitrary
// nested fields as response headers.
func CodexRetryAfter(status int, limit CodexLimit, body []byte, now time.Time, headers ...http.Header) *time.Duration {
	switch status {
	case 408, 429, 500, 502, 503, 504, 520, 521, 522, 523, 524, 525, 526:
	default:
		return nil
	}
	if status == 429 && (limit == CodexAccountQuota || limit == CodexModelQuota) {
		if reset := codexQuotaReset(codexFailureNode(gjson.ParseBytes(body)), now); reset != nil {
			return reset
		}
	}
	for _, header := range headers {
		if values := header.Values("Retry-After"); len(values) > 0 {
			return parseCodexRetryHeader(values[0], now)
		}
	}
	if !bytes.Contains(body, []byte("headers")) || !gjson.ValidBytes(body) {
		return nil
	}
	root := gjson.ParseBytes(body)
	for _, path := range []string{"headers", "body.headers", "response.headers", "error.headers", "body.error.headers", "response.error.headers"} {
		node := root.Get(path)
		if !node.IsObject() {
			continue
		}
		var found bool
		var delay *time.Duration
		node.ForEach(func(key, value gjson.Result) bool {
			if !strings.EqualFold(strings.TrimSpace(key.Str), "Retry-After") {
				return true
			}
			found = true
			if value.Type == gjson.String || value.Type == gjson.Number {
				delay = parseCodexRetryHeader(value.String(), now)
			}
			return false
		})
		// Even an invalid outer value shadows lower-priority hints.
		if found {
			return delay
		}
	}
	return nil
}

func parseCodexRetryHeader(value string, now time.Time) *time.Duration {
	value = strings.TrimSpace(value)
	var delay time.Duration
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		const maxSeconds = uint64((1<<63 - 1) / int64(time.Second))
		delay = time.Duration(min(seconds, maxSeconds)) * time.Second
	} else if at, errTime := http.ParseTime(value); errTime == nil {
		delay = max(0, at.Sub(now))
	} else {
		return nil
	}
	return &delay
}
