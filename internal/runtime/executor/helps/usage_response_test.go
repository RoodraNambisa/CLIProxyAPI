package helps

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageStreamMetadataAndFinalModel(t *testing.T) {
	first, hasUsage := ParseGeminiStreamUsage([]byte(`{"modelVersion":"early"}`))
	if hasUsage || first.ResponseModel != "early" {
		t.Fatal("metadata was lost or triggered premature termination")
	}
	var buffer StreamUsageBuffer
	for _, payload := range []string{
		`{"model":"preliminary","service_tier":"auto"}`,
		`{"usage":{"total_tokens":3}}`,
		`{"response":{"service_tier":"priority","model":"actual"}}`,
		`{"model":{"name":"invalid"},"choices":[{"model":"ignore"}]}`,
	} {
		buffer.ObserveOpenAIStream([]byte(payload))
	}
	detail, ok := buffer.Detail()
	if !ok || detail.ResponseModel != "actual" || detail.ResponseServiceTier != "priority" || detail.TotalTokens != 3 {
		t.Fatalf("wrong metadata: %+v", detail)
	}
	if got := ParseOpenAIUsage([]byte(`{"output":[{"model":"tool"}],"service_tier":1}`)); got != (usage.Detail{}) {
		t.Fatalf("unrelated metadata: %+v", got)
	}
	reporter := NewUsageReporter(t.Context(), "claude", "alias", nil)
	reporter.ObserveClaudeStreamUsage([]byte(`{"type":"message_start","message":{"model":"served","usage":{"input_tokens":4,"service_tier":"standard"}}}`))
	reporter.ObserveClaudeStreamUsage([]byte(`{"type":"message_delta","usage":{"output_tokens":3}}`))
	if got := reporter.observedDetail; got.ResponseModel != "served" || got.ResponseServiceTier != "standard" || got.TotalTokens != 7 {
		t.Fatalf("claude: %+v", got)
	}
	if got := ParseGeminiUsage([]byte(`{"modelVersion":"served","usageMetadata":{"trafficType":"ON_DEMAND","totalTokenCount":9}}`)); got.ResponseModel != "served" || got.ResponseServiceTier != "ON_DEMAND" || got.TotalTokens != 9 {
		t.Fatalf("gemini: %+v", got)
	}
}
