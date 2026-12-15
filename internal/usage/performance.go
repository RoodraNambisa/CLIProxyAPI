package usage

import (
	"strings"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Store additive counters, never rounded rates. The latency population includes
// failures, whereas output speed needs a completed generation with both values.
// Old archives without timings contribute to neither denominator.
type performanceTotals struct {
	LatencySamples  int64 `json:"latency_samples,omitempty"`
	TotalLatencyMs  int64 `json:"total_latency_ms,omitempty"`
	TPSSamples      int64 `json:"tps_samples,omitempty"`
	TPSOutputTokens int64 `json:"tps_output_tokens,omitempty"`
	TPSDurationMs   int64 `json:"tps_duration_ms,omitempty"`
}

// PerformanceSummary exposes the denominators so clients can distinguish
// partial historical coverage from a true zero and combine disjoint groups.
type PerformanceSummary struct {
	performanceTotals
	AverageLatencyMs float64 `json:"average_latency_ms,omitempty"`
	TPS              float64 `json:"tps,omitempty"`
}

func (d *RequestDetail) performance() performanceTotals {
	if d.LatencyMs <= 0 || !d.countsAsRequest() {
		return performanceTotals{}
	}
	sample := performanceTotals{LatencySamples: 1, TotalLatencyMs: d.LatencyMs}
	// OutputTokens already includes reasoning. TTFT can be an observed
	// reasoning summary or a tool call, and cannot time hidden generation.
	if d.Failed || d.StatusCode >= 400 || d.UpstreamStatusCode >= 400 ||
		!coreusage.GenerateEnabled(d.Generate) || d.ImageAggregation.Role != "" ||
		(d.Execution.Status != coreusage.StatusUnset && d.Execution.Status != coreusage.StatusCompleted) ||
		d.Tokens.OutputTokens <= 0 || d.Tokens.ReasoningTokens < 0 || d.Tokens.ReasoningTokens > d.Tokens.OutputTokens {
		return sample
	}
	if m := d.Tokens.ModalityTokens; m != nil &&
		(m.ImageOutputTokens != nil && *m.ImageOutputTokens > 0 ||
			m.AudioOutputTokens != nil && *m.AudioOutputTokens > 0) {
		return sample
	}
	if nonTextEndpoint(d.RequestPath) {
		return sample
	}
	sample.TPSSamples = 1
	sample.TPSOutputTokens = d.Tokens.OutputTokens
	sample.TPSDurationMs = d.LatencyMs
	return sample
}

func nonTextEndpoint(path string) bool {
	switch path {
	case "", "/v1/responses", "/v1/chat/completions", "/v1/messages":
		return false
	}
	for part := range strings.SplitSeq(path, "/") {
		switch part {
		case "images", "audio", "embeddings", "realtime":
			return true
		}
	}
	return false
}

func (p *performanceTotals) merge(v performanceTotals) {
	p.LatencySamples = saturatingAddInt64(p.LatencySamples, v.LatencySamples)
	p.TotalLatencyMs = saturatingAddInt64(p.TotalLatencyMs, v.TotalLatencyMs)
	p.TPSSamples = saturatingAddInt64(p.TPSSamples, v.TPSSamples)
	p.TPSOutputTokens = saturatingAddInt64(p.TPSOutputTokens, v.TPSOutputTokens)
	p.TPSDurationMs = saturatingAddInt64(p.TPSDurationMs, v.TPSDurationMs)
}

func (p *performanceTotals) remove(v performanceTotals) {
	p.LatencySamples = subtractNonNegativeInt64(p.LatencySamples, v.LatencySamples)
	p.TotalLatencyMs = subtractNonNegativeInt64(p.TotalLatencyMs, v.TotalLatencyMs)
	p.TPSSamples = subtractNonNegativeInt64(p.TPSSamples, v.TPSSamples)
	p.TPSOutputTokens = subtractNonNegativeInt64(p.TPSOutputTokens, v.TPSOutputTokens)
	p.TPSDurationMs = subtractNonNegativeInt64(p.TPSDurationMs, v.TPSDurationMs)
}

func (p performanceTotals) summary() PerformanceSummary {
	out := PerformanceSummary{performanceTotals: p}
	if p.LatencySamples > 0 {
		out.AverageLatencyMs = float64(p.TotalLatencyMs) / float64(p.LatencySamples)
	}
	if p.TPSDurationMs > 0 {
		out.TPS = float64(p.TPSOutputTokens) * 1000 / float64(p.TPSDurationMs)
	}
	return out
}

func (p performanceTotals) valid(requests, successes, output int64) bool {
	return p.LatencySamples >= 0 && p.LatencySamples <= requests &&
		p.TotalLatencyMs >= p.LatencySamples && (p.LatencySamples == 0) == (p.TotalLatencyMs == 0) &&
		p.TPSSamples >= 0 && p.TPSSamples <= successes && p.TPSSamples <= p.LatencySamples &&
		p.TPSDurationMs >= p.TPSSamples && p.TPSDurationMs <= p.TotalLatencyMs &&
		p.TotalLatencyMs-p.TPSDurationMs >= p.LatencySamples-p.TPSSamples &&
		(p.LatencySamples != p.TPSSamples || p.TotalLatencyMs == p.TPSDurationMs) &&
		p.TPSOutputTokens >= p.TPSSamples && p.TPSOutputTokens <= output &&
		(p.TPSSamples > 0 || p.TPSOutputTokens == 0 && p.TPSDurationMs == 0)
}
