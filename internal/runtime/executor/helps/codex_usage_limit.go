package helps

import (
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

// IsCodexUsageLimitError requires an explicit quota identifier on the active error.
func IsCodexUsageLimitError(body []byte) bool {
	kind := ClassifyCodexLimit(body)
	return kind == CodexModelQuota || kind == CodexAccountQuota
}

// CodexUsageLimitRetryAfter accepts the error envelopes used by HTTP, SSE and
// WebSocket. Absolute recovery time wins; invalid or elapsed time may fall back
// to positive relative seconds. Invalid hints leave the existing backoff intact.
func CodexUsageLimitRetryAfter(body []byte, now time.Time) *time.Duration {
	if !IsCodexUsageLimitError(body) {
		return nil
	}
	return codexQuotaReset(codexFailureNode(gjson.ParseBytes(body)), now)
}

func codexQuotaReset(node gjson.Result, now time.Time) *time.Duration {
	const maxDuration = time.Duration(1<<63 - 1)
	if seconds, ok := codexQuotaResetSeconds(node.Get("resets_at")); ok {
		delay := time.Unix(seconds, 0).Sub(now)
		if delay > 0 && delay < maxDuration {
			return &delay
		}
	}
	if seconds, ok := codexQuotaResetSeconds(node.Get("resets_in_seconds")); ok && seconds <= int64(maxDuration/time.Second) {
		delay := time.Duration(seconds) * time.Second
		return &delay
	}
	return nil
}

func codexQuotaResetSeconds(value gjson.Result) (int64, bool) {
	if value.Type != gjson.Number && value.Type != gjson.String {
		return 0, false
	}
	seconds, err := strconv.ParseInt(strings.TrimSpace(value.String()), 10, 64)
	return seconds, err == nil && seconds > 0
}
