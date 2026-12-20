package helps

import (
	"bytes"
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// StreamUsageBuffer keeps the final token usage while retaining a service tier
// reported on an earlier stream event.
type StreamUsageBuffer struct {
	claude *claudeStreamUsage
	detail usage.Detail
	ok     bool
}

var (
	openAIStreamModelMarker       = []byte(`"model"`)
	openAIStreamUsageMarker       = []byte(`"usage"`)
	openAIStreamServiceTierMarker = []byte(`"service_tier"`)
)

// Observe records a candidate usage detail.
func (b *StreamUsageBuffer) Observe(detail usage.Detail, ok bool) {
	if b == nil || (!ok && detail.ResponseModel == "" && detail.ResponseServiceTier == "") {
		return
	}
	media := b.detail.ModalityTokens
	media.Overlay(detail.ModalityTokens)
	if (detail.ResponseServiceTier != "" || detail.ResponseModel != "" || detail.ModalityTokens != (usage.ModalityTokens{})) && !hasNonZeroTokenUsage(detail) {
		preserveResponseMetadata(&detail, b.detail)
		b.detail.ResponseServiceTier, b.detail.ResponseModel = detail.ResponseServiceTier, detail.ResponseModel
	} else {
		preserveResponseMetadata(&detail, b.detail)
		b.detail = detail
	}
	b.detail.ModalityTokens = media
	b.ok = true
}

// ObserveOpenAIStream skips repeated metadata on ordinary chat deltas.
func (b *StreamUsageBuffer) ObserveOpenAIStream(line []byte) {
	if b == nil {
		return
	}
	if b.detail.ResponseModel != "" && !bytes.Contains(line, []byte(`\u`)) &&
		!bytes.Contains(line, []byte(`"modelVersion"`)) &&
		unchangedStreamField(line, openAIStreamModelMarker, b.detail.ResponseModel) &&
		unchangedStreamField(line, openAIStreamServiceTierMarker, b.detail.ResponseServiceTier) &&
		unchangedStreamField(line, openAIStreamUsageMarker, "") {
		return
	}
	b.Observe(ParseOpenAIStreamUsage(line))
}

// Publish stages the buffered usage detail until the reporter records a
// successful terminal event. The method name is retained for compatibility.
func (b *StreamUsageBuffer) Publish(_ context.Context, reporter *UsageReporter) bool {
	if b == nil || !b.ok || reporter == nil {
		return false
	}
	reporter.Observe(b.detail)
	return true
}

// Detail returns the buffered usage detail.
func (b *StreamUsageBuffer) Detail() (usage.Detail, bool) {
	if b == nil || !b.ok {
		return usage.Detail{}, false
	}
	return b.detail, true
}

func JSONPayload(line []byte) []byte {
	return jsonPayload(line)
}

func jsonPayload(line []byte) []byte {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	if bytes.Equal(trimmed, []byte("[DONE]")) {
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("event:")) {
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("data:")) {
		trimmed = bytes.TrimSpace(trimmed[len("data:"):])
	}
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil
	}
	return trimmed
}
