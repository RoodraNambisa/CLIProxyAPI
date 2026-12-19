package helps

import "testing"

func TestInteractionsUsageModalitiesAndThoughts(t *testing.T) {
	detail, ok := ParseInteractionsStreamUsage([]byte(`data: {"event_type":"interaction.completed","interaction":{"usage":{"total_input_tokens":10,"total_tool_use_tokens":2,"total_output_tokens":8,"total_tokens":20,"total_thought_tokens":3,"input_tokens_by_modality":[{"modality":"image","tokens":4}],"tool_use_tokens_by_modality":[{"modality":"image","tokens":2}],"output_tokens_by_modality":[{"modality":"audio","tokens":5},{"modality":"image","tokens":0}],"cached_tokens_by_modality":[{"modality":"audio","tokens":1}]}}}`))
	if !ok || detail.InputTokens != 12 || detail.OutputTokens != 8 || detail.ReasoningTokens != 3 || detail.TotalTokens != 20 {
		t.Fatalf("inclusive output counted twice: %+v", detail)
	}
	if detail.ImageInputTokens == nil || *detail.ImageInputTokens != 6 || detail.AudioOutputTokens == nil || *detail.AudioOutputTokens != 5 || detail.ImageOutputTokens == nil || *detail.ImageOutputTokens != 0 || detail.CachedAudioTokens == nil || *detail.CachedAudioTokens != 1 {
		t.Fatalf("modality detail = %+v", detail)
	}
}

func TestGeminiFilteredUsageAliases(t *testing.T) {
	detail, ok := ParseGeminiStreamUsage([]byte(`data: {"usageMetadata":null,"cpa_usage_metadata":{"prompt_token_count":7,"tool_use_prompt_token_count":2,"candidates_token_count":5,"thoughts_token_count":3,"cached_content_token_count":4}}`))
	if !ok || detail.InputTokens != 9 || detail.OutputTokens != 8 || detail.ReasoningTokens != 3 || detail.TotalTokens != 17 || detail.CachedTokens != 4 {
		t.Fatalf("filtered usage = %+v", detail)
	}
}

func TestGeminiUsageAuthoritativeTerminalReplacesProvisionalEstimate(t *testing.T) {
	reporter := NewUsageReporter(t.Context(), "gemini", "fixture", nil)
	reporter.ObserveGeminiUsage(ParseGeminiUsage([]byte(`{"modelVersion":"fixture-model","usageMetadata":{"promptTokenCount":36,"candidatesTokenCount":2,"thoughtsTokenCount":56,"totalTokenCount":94}}`)), false)
	reporter.ObserveGeminiUsage(ParseGeminiUsage([]byte(`{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15}}`)), true)
	d := reporter.observedDetail
	if d.InputTokens != 10 || d.OutputTokens != 5 || d.ReasoningTokens != 0 || d.TotalTokens != 15 || d.ResponseModel != "fixture-model" {
		t.Fatalf("terminal usage retained stale counters: %+v", d)
	}
	reporter = NewUsageReporter(t.Context(), "gemini-interactions", "fixture", nil)
	reporter.ObserveGeminiUsage(ParseInteractionsUsage([]byte(`{"usage":{"total_input_tokens":2,"total_output_tokens":3,"total_thought_tokens":5,"total_tokens":10}}`)), false)
	reporter.ObserveGeminiUsage(ParseInteractionsUsage([]byte(`{"usage":{"total_input_tokens":2,"total_output_tokens":4,"total_tokens":11}}`)), true)
	d = reporter.observedDetail
	if d.OutputTokens != 9 || d.ReasoningTokens != 5 || d.TotalTokens != 11 {
		t.Fatalf("partial terminal lost earlier reasoning: %+v", d)
	}
}
