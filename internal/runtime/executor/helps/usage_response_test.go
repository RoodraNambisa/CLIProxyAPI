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

func TestStreamUsageRepeatedModelKeepsUpdates(t *testing.T) {
	var buffer StreamUsageBuffer
	for _, line := range []string{
		`data: {"model":"chat-a","choices":[]}`,
		`data: {"model": "chat-a", "choices":[{"delta":{"content":"fragment"}}]}`,
		`data: {"model":"chat-a","usage":null,"response":{"usage":{"total_tokens":7}}}`,
		`data: {"model":"chat-a","service_tier":"priority"}`,
		`data: {"model":"chat-a","response":{"model":"chat-b"}}`,
	} {
		buffer.ObserveOpenAIStream([]byte(line))
	}
	detail, ok := buffer.Detail()
	if !ok || detail.ResponseModel != "chat-b" || detail.TotalTokens != 7 || detail.ResponseServiceTier != "priority" {
		t.Fatalf("lost usage or final metadata: %+v", detail)
	}
	buffer.ObserveOpenAIStream([]byte(`data: {"model":"chat-c"}`))
	if latest, _ := buffer.Detail(); latest.ResponseModel != "chat-c" {
		t.Fatal("ignored a changed model on a metadata-only chunk")
	}
	buffer.ObserveOpenAIStream([]byte(`data: {"model":"chat-c","\u0075sage":{"total_tokens":11}}`))
	if latest, _ := buffer.Detail(); latest.TotalTokens != 11 {
		t.Fatal("ignored usage with an escaped key")
	}
	buffer.ObserveOpenAIStream([]byte(`data: {"model":"chat-c","service_tier":"default","usage":null}`))
	buffer.ObserveOpenAIStream([]byte(`data: {"modelVersion":"chat-d"}`))
	if latest, _ := buffer.Detail(); latest.ResponseModel != "chat-d" || latest.ResponseServiceTier != "default" {
		t.Fatal("ignored a new model version or service tier")
	}
}

func BenchmarkUsageRepeatedChatModel(b *testing.B) {
	var buffer StreamUsageBuffer
	line := []byte(`data: {"id":"test","object":"chat.completion.chunk","model":"chat-2026-01-01","choices":[{"delta":{"content":"word"},"index":0}],"usage":null}`)
	buffer.ObserveOpenAIStream(line)
	b.ReportAllocs()
	for b.Loop() {
		buffer.ObserveOpenAIStream(line)
	}
}
