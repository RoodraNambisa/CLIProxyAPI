package helps

import (
	"bytes"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func usageString(data []byte, limit int, paths ...string) string {
	for _, path := range paths {
		node := gjson.GetBytes(data, path)
		if node.Type != gjson.String {
			continue
		}
		value := strings.TrimSpace(node.Str)
		if value != "" && len(value) <= limit && !strings.ContainsAny(value, "\r\n\x00") {
			return strings.Clone(value)
		}
	}
	return ""
}

// Look only at provider envelopes, never model fields inside tool arguments.
func responseMetadata(data []byte, detail usage.Detail) usage.Detail {
	escaped := bytes.Contains(data, []byte(`\u`))
	if escaped || bytes.Contains(data, []byte(`"model`)) {
		if model := usageString(data, 512, "response.model", "model", "modelVersion", "response.modelVersion", "message.model", "interaction.model"); model != "" {
			detail.ResponseModel = model
		}
	}
	if escaped || bytes.Contains(data, openAIStreamServiceTierMarker) {
		if tier := usageString(data, 128, "response.service_tier", "service_tier", "interaction.service_tier", "usage.service_tier", "message.usage.service_tier", "response.usage.service_tier"); tier != "" {
			detail.ResponseServiceTier = tier
		}
	}
	return detail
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
