package helps

import (
	"bytes"
	"strings"
	"sync"
	"time"

	geministream "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/stream"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var stopChunkWithoutUsage sync.Map

func rememberStopWithoutUsage(traceID string) {
	stopChunkWithoutUsage.Store(traceID, struct{}{})
	time.AfterFunc(10*time.Minute, func() { stopChunkWithoutUsage.Delete(traceID) })
}

// GeminiTerminalAwaitsUsage reports whether a terminal stop event omits usage
// that may arrive in a follow-up event.
func GeminiTerminalAwaitsUsage(payload []byte) bool {
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return false
	}
	if gjson.GetBytes(payload, "candidates.0.finishReason").String() != "" || gjson.GetBytes(payload, "candidates.0.finish_reason").String() != "" {
		return !geministream.HasCounters(gjson.GetBytes(payload, "usageMetadata")) && !geministream.HasCounters(gjson.GetBytes(payload, "usage_metadata"))
	}
	return isStopChunkWithoutUsage(payload)
}

// FilterGeminiStreamUsage keeps a trailing usage frame intact even without a
// trace ID. Terminal state belongs to this request only.
func FilterGeminiStreamUsage(payload []byte, terminalSeen bool) []byte {
	if terminalSeen || gjson.GetBytes(payload, "candidates.0.finish_reason").String() != "" {
		return payload
	}
	filtered, _ := StripUsageMetadataFromJSON(payload)
	return filtered
}

// FilterSSEUsageMetadata removes usageMetadata from SSE events that are not
// terminal (finishReason != "stop"). Stop chunks are left untouched. This
// function is shared between aistudio and antigravity executors.
func FilterSSEUsageMetadata(payload []byte) []byte {
	if len(payload) == 0 {
		return payload
	}

	lines := bytes.Split(payload, []byte("\n"))
	modified := false
	foundData := false
	for idx, line := range lines {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || !bytes.HasPrefix(trimmed, []byte("data:")) {
			continue
		}
		foundData = true
		dataIdx := bytes.Index(line, []byte("data:"))
		if dataIdx < 0 {
			continue
		}
		rawJSON := bytes.TrimSpace(line[dataIdx+5:])
		traceID := gjson.GetBytes(rawJSON, "traceId").String()
		if isStopChunkWithoutUsage(rawJSON) && traceID != "" {
			rememberStopWithoutUsage(traceID)
			continue
		}
		if traceID != "" {
			if _, ok := stopChunkWithoutUsage.Load(traceID); ok && hasUsageMetadata(rawJSON) {
				stopChunkWithoutUsage.Delete(traceID)
				continue
			}
		}

		cleaned, changed := StripUsageMetadataFromJSON(rawJSON)
		if !changed {
			continue
		}
		var rebuilt []byte
		rebuilt = append(rebuilt, line[:dataIdx]...)
		rebuilt = append(rebuilt, []byte("data:")...)
		if len(cleaned) > 0 {
			rebuilt = append(rebuilt, ' ')
			rebuilt = append(rebuilt, cleaned...)
		}
		lines[idx] = rebuilt
		modified = true
	}
	if !modified {
		if !foundData {
			// Handle payloads that are raw JSON without SSE data: prefix.
			trimmed := bytes.TrimSpace(payload)
			cleaned, changed := StripUsageMetadataFromJSON(trimmed)
			if !changed {
				return payload
			}
			return cleaned
		}
		return payload
	}
	return bytes.Join(lines, []byte("\n"))
}

// StripUsageMetadataFromJSON drops usageMetadata unless finishReason is present (terminal).
// It handles both formats:
// - Aistudio: candidates.0.finishReason
// - Antigravity: response.candidates.0.finishReason
func StripUsageMetadataFromJSON(rawJSON []byte) ([]byte, bool) {
	jsonBytes := bytes.TrimSpace(rawJSON)
	if len(jsonBytes) == 0 || !gjson.ValidBytes(jsonBytes) {
		return rawJSON, false
	}

	// Check for finishReason in both aistudio and antigravity formats
	finishReason := gjson.GetBytes(jsonBytes, "candidates.0.finishReason")
	if !finishReason.Exists() {
		finishReason = gjson.GetBytes(jsonBytes, "response.candidates.0.finishReason")
	}
	terminalReason := finishReason.Exists() && strings.TrimSpace(finishReason.String()) != ""

	// Terminal chunk: keep as-is.
	if terminalReason {
		return rawJSON, false
	}

	if !hasUsageMetadata(jsonBytes) {
		return rawJSON, false
	}

	cleaned := jsonBytes
	var changed bool
	for _, item := range []struct {
		source string
		target string
	}{
		{source: "usageMetadata", target: "cpaUsageMetadata"},
		{source: "usage_metadata", target: "cpaUsageMetadata"},
		{source: "response.usageMetadata", target: "response.cpaUsageMetadata"},
		{source: "response.usage_metadata", target: "response.cpaUsageMetadata"},
	} {
		usageMetadata := gjson.GetBytes(cleaned, item.source)
		if !usageMetadata.Exists() {
			continue
		}
		cleaned, _ = sjson.SetRawBytes(cleaned, item.target, []byte(usageMetadata.Raw))
		cleaned, _ = sjson.DeleteBytes(cleaned, item.source)
		changed = true
	}

	return cleaned, changed
}

func hasUsageMetadata(jsonBytes []byte) bool {
	if len(jsonBytes) == 0 || !gjson.ValidBytes(jsonBytes) {
		return false
	}
	if gjson.GetBytes(jsonBytes, "usageMetadata").Exists() {
		return true
	}
	if gjson.GetBytes(jsonBytes, "response.usageMetadata").Exists() {
		return true
	}
	if gjson.GetBytes(jsonBytes, "usage_metadata").Exists() {
		return true
	}
	if gjson.GetBytes(jsonBytes, "response.usage_metadata").Exists() {
		return true
	}
	return false
}

func isStopChunkWithoutUsage(jsonBytes []byte) bool {
	if len(jsonBytes) == 0 || !gjson.ValidBytes(jsonBytes) {
		return false
	}
	finishReason := gjson.GetBytes(jsonBytes, "candidates.0.finishReason")
	if !finishReason.Exists() {
		finishReason = gjson.GetBytes(jsonBytes, "response.candidates.0.finishReason")
	}
	trimmed := strings.TrimSpace(finishReason.String())
	if !finishReason.Exists() || trimmed == "" {
		return false
	}
	return !hasUsageMetadata(jsonBytes)
}
