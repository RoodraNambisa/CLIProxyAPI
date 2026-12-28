package helps

import (
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestClaudeUsageReporterUsesExactPartialSnapshots(t *testing.T) {
	reporter := NewUsageReporter(t.Context(), "claude", "model", nil)
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"type":"message_start","message":{"usage":{"input_tokens":2,"cache_read_input_tokens":4,"cache_creation_input_tokens":5}}}`))
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"type":"message_delta","usage":{"output_tokens":3,"thinking_tokens":2}}`))
	want := usage.Detail{InputTokens: 11, OutputTokens: 3, CachedTokens: 4, CacheCreationTokens: 5, ReasoningTokens: 2, TotalTokens: 14}
	if reporter.observedDetail != want {
		t.Fatal("partial snapshot lost counters or estimated reasoning")
	}
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"usage":{"input_tokens":1,"cache_read_input_tokens":0,"thinking_tokens":0}}`))
	want.InputTokens, want.CachedTokens, want.ReasoningTokens, want.TotalTokens = 6, 0, 0, 9
	if reporter.observedDetail != want {
		t.Fatal("zero correction was ignored by generic usage merging")
	}
	for _, line := range []string{`event: ping`, `data: {"type":"content_block_delta","delta":{"text":"usage"}}`, `data: {"usage":{"input_tokens":"8"}}`, `data: {"usage":`} {
		reporter.ObserveClaudeStreamUsage([]byte(line))
		if reporter.observedDetail != want {
			t.Fatal("non-usage data replaced the current snapshot")
		}
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() { reporter.ObserveClaudeStreamUsage([]byte(`data: {"usage":{"output_tokens":3}}`)) })
	}
	wg.Wait()
	if reporter.observedDetail != want {
		t.Fatal("concurrent observation changed complete counters")
	}
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"type":"message_stop"}`))
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"usage":{"output_tokens":999}}`))
	if reporter.observedDetail != want {
		t.Fatal("late counters replaced terminal usage")
	}
	reporter = NewUsageReporter(t.Context(), "claude", "new-request", nil)
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"usage":{"input_tokens":9}}`))
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"type":"message_start","message":{"id":"reset"}}`))
	if reporter.observed || reporter.observedDetail != (usage.Detail{}) {
		t.Fatal("new message retained old counts")
	}
	reporter.published = true
	reporter.ObserveClaudeStreamUsage([]byte(`data: {"usage":{"output_tokens":9}}`))
	if reporter.observed {
		t.Fatal("published usage was mutated")
	}
}

func TestClaudeUsageParsersReadStartAndReasoningWithoutDoubleCounting(t *testing.T) {
	for _, line := range []string{
		`data: {"type":"message_start","message":{"usage":{"input_tokens":2,"output_tokens":5,"cache_read_input_tokens":3,"cache_creation_input_tokens":4,"output_tokens_details":{"thinking_tokens":2}}}}`,
		`data: {"usage":{"input_tokens":2,"output_tokens":5,"cache_read_input_tokens":3,"cache_creation_input_tokens":4,"thinking_tokens":2}}`,
	} {
		detail, ok := ParseClaudeStreamUsage([]byte(line))
		if !ok || detail != (usage.Detail{InputTokens: 9, OutputTokens: 5, CachedTokens: 3, CacheCreationTokens: 4, ReasoningTokens: 2, TotalTokens: 14}) {
			t.Fatal("stream usage parser lost documented counts")
		}
	}
}

func TestCopilotClaudeUsageMatchesNativePartialSnapshots(t *testing.T) {
	var buffer StreamUsageBuffer
	native := NewUsageReporter(t.Context(), "claude", "alias", nil)
	observe := func(line string) usage.Detail {
		t.Helper()
		native.ObserveClaudeStreamUsage([]byte(line))
		buffer.ObserveCopilotClaude([]byte(line))
		got, ok := buffer.Detail()
		if ok != native.observed || got != native.observedDetail {
			t.Errorf("Copilot %+v, native %+v", got, native.observedDetail)
		}
		return got
	}
	observe(`data: {"type":"message_start","message":{"model":"served","usage":{"input_tokens":10,"cache_read_input_tokens":90,"output_tokens":1,"service_tier":"standard"}}}`)
	got := observe(`data: {"type":"message_delta","usage":{"input_tokens":10,"output_tokens":5}}`)
	if got.InputTokens != 100 || got.CachedTokens != 90 || got.TotalTokens != 105 || got.ResponseModel != "served" || got.ResponseServiceTier != "standard" {
		t.Fatalf("lost cached input or metadata: %+v", got)
	}
	observe(`data: {"type":"message_delta","usage":{"cache_creation_input_tokens":4,"thinking_tokens":2}}`)
	got = observe(`data: {"type":"message_delta","usage":{"cache_read_input_tokens":0,"thinking_tokens":0,"output_tokens":2}}`)
	if got.TotalTokens != 16 || got.InputTokens != 14 || got.CachedTokens != 0 || got.ReasoningTokens != 0 {
		t.Fatal("ignored zero correction or retained a stale total")
	}
	observe(`data: {"type":"message_stop"}`)
	observe(`data: {"usage":{"output_tokens":999}}`)
	reporter := NewUsageReporter(t.Context(), "copilot", "alias", nil)
	if !buffer.Publish(t.Context(), reporter) || reporter.observedDetail != got {
		t.Fatal("buffered result changed on publication")
	}
}

func TestClaudeUsageStopNeedsConfirmedTerminal(t *testing.T) {
	for reason, want := range map[string]usage.IncompleteReason{"refusal": usage.IncompleteFilter, "max_tokens": usage.IncompleteTokens, "end_turn": usage.IncompleteUnset, "tool_use": usage.IncompleteUnset} {
		st := NewUsageReporter(t.Context(), "claude", "model", nil)
		st.ObserveClaudeStreamUsage([]byte(`data: {"type":"message_delta","delta":{"stop_reason":"` + reason + `"}}`))
		if st.responseExecution.Status != usage.StatusUnset {
			t.Fatal("premature terminal")
		}
		st.ObserveClaudeStreamUsage([]byte(`data: {"type":"message_stop"}`))
		full := NewUsageReporter(t.Context(), "claude", "model", nil)
		full.ObserveClaudeMessageStop([]byte(`{"stop_reason":"` + reason + `"}`))
		for _, reporter := range []*UsageReporter{st, full} {
			got := reporter.responseExecution
			if got.IncompleteReason != want || (got.Status == usage.StatusIncomplete) != (want != usage.IncompleteUnset) {
				t.Errorf("reason %s => %v / %v", reason, got.Status, got.IncompleteReason)
			}
		}
	}
}
