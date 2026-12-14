package helps

import (
	"bytes"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

const (
	responseModelLimit = 512
	responseTierLimit  = 128
)

func cleanUsageString(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len(value) > limit || strings.ContainsAny(value, "\r\n\x00") {
		return ""
	}
	return strings.Clone(value)
}

func usageString(data []byte, limit int, paths ...string) string {
	for _, path := range paths {
		node := gjson.GetBytes(data, path)
		if node.Type != gjson.String {
			continue
		}
		if value := cleanUsageString(node.Str, limit); value != "" {
			return value
		}
	}
	return ""
}

// Look only at provider envelopes, never model fields inside tool arguments.
func responseMetadata(data []byte, detail usage.Detail) usage.Detail {
	escaped := bytes.Contains(data, []byte(`\u`))
	if escaped || bytes.Contains(data, []byte(`"model`)) {
		if model := usageString(data, responseModelLimit, "response.model", "model", "modelVersion", "response.modelVersion", "message.model", "interaction.model"); model != "" {
			detail.ResponseModel = model
		}
	}
	if escaped || bytes.Contains(data, openAIStreamServiceTierMarker) {
		if tier := usageString(data, responseTierLimit, "response.service_tier", "service_tier", "interaction.service_tier", "usage.service_tier", "message.usage.service_tier", "response.usage.service_tier"); tier != "" {
			detail.ResponseServiceTier = tier
		}
	}
	return detail
}

// Only skip absent fields, nulls and identical plain strings. Multiple
// occurrences, escapes and non-null usage objects need envelope-aware parsing.
func unchangedStreamField(line, marker []byte, previous string) bool {
	_, tail, found := bytes.Cut(line, marker)
	if !found {
		return true
	}
	tail, ok := bytes.CutPrefix(bytes.TrimSpace(tail), []byte(":"))
	if !ok || bytes.Contains(tail, marker) {
		return false
	}
	value := bytes.TrimSpace(tail)
	if bytes.HasPrefix(value, []byte("null")) {
		return true
	}
	n := len(previous)
	return n > 0 && len(value) >= n+2 && value[0] == '"' && value[n+1] == '"' &&
		string(value[1:n+1]) == previous && !strings.ContainsAny(previous, `"\`)
}

func preserveResponseMetadata(detail *usage.Detail, previous usage.Detail) {
	if detail.ResponseModel == "" {
		detail.ResponseModel = previous.ResponseModel
	}
	if detail.ResponseServiceTier == "" {
		detail.ResponseServiceTier = previous.ResponseServiceTier
	}
}

// ObserveResponseMetadata retains early metadata independently of terminal usage.
// No stream frame or response body is retained by the reporter.
func (r *UsageReporter) ObserveResponseMetadata(data []byte) {
	if r == nil {
		return
	}
	detail := responseMetadata(data, usage.Detail{})
	if (detail.ResponseModel != "" || detail.ResponseServiceTier != "") && gjson.ValidBytes(data) {
		r.Observe(detail)
	}
}
