package stream

import (
	"bytes"
	"testing"
)

func TestSplitUsageOwnsIdentifiersAndCounters(t *testing.T) {
	var u Usage
	frame := append([]byte(`{"model_version":"example","response_id":"reply-1","candidates":[{"finish_reason":"FINISH_REASON_UNSPECIFIED","content":{"parts":[{"inlineData":{"data":"`), bytes.Repeat([]byte{'a'}, 1<<20)...)
	frame = append(frame, []byte(`"}}]}}],"cpa_usage_metadata":{"prompt_token_count":11,"thoughts_token_count":4}}`)...)
	u.ObserveIdentity(frame)
	if u.Observe(frame) || u.FinishReason != "" {
		t.Fatal("a provisional frame was treated as final")
	}
	clear(frame)
	if u.Metadata.Get("prompt_token_count").Int() != 11 || len(u.Metadata.Raw) > 100 {
		t.Fatal("usage retained or borrowed the media frame")
	}
	u.ObserveIdentity([]byte(`{"modelVersion":"changed","responseId":"reply-2"}`))
	if u.ModelVersion != "example" || u.ResponseID != "reply-1" {
		t.Fatal("the first response identity changed")
	}
	if u.Observe([]byte(`{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"trafficType":"ON_DEMAND"}}`)) || u.FinishReason != "STOP" {
		t.Fatal("traffic data is not a usage report")
	}
	tail := []byte(`{"usage_metadata":{"prompt_token_count":11,"tool_use_prompt_token_count":3,"candidates_token_count":5}}`)
	if !u.Observe(tail) || !u.Authoritative {
		t.Fatal("usage tail was not accepted")
	}
	clear(tail)
	if u.Observe([]byte(`{"cpaUsageMetadata":{"totalTokenCount":231}}`)) {
		t.Fatal("a provisional report replaced the final one")
	}
	raw := u.Metadata.Raw
	for range 2 {
		counts := u.Counts()
		if counts.Get("totalTokenCount").Int() != 23 || counts.Get("thoughtsTokenCount").Int() != 4 {
			t.Fatalf("unexpected counts %s", counts.Raw)
		}
	}
	if raw != u.Metadata.Raw || u.Metadata.Get("totalTokenCount").Exists() || u.Metadata.Get("thoughtsTokenCount").Exists() {
		t.Fatal("derived totals modified passthrough metadata")
	}
}

func TestRespectFinalUsageWhenRecoveringThoughtTokens(t *testing.T) {
	for _, tc := range []struct {
		name, tail      string
		thoughts, total int64
	}{
		{"matching", `{"promptTokenCount":10,"candidatesTokenCount":6,"totalTokenCount":19}`, 3, 19},
		{"different prompt", `{"promptTokenCount":11,"candidatesTokenCount":6}`, 0, 17},
		{"different total", `{"promptTokenCount":10,"candidatesTokenCount":6,"totalTokenCount":16}`, 0, 16},
		{"explicit zero", `{"prompt_token_count":10,"thoughts_token_count":0,"candidates_token_count":6}`, 0, 16},
		{"cache included in input", `{"promptTokenCount":10,"cachedContentTokenCount":4,"candidatesTokenCount":6}`, 3, 19},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var u Usage
			u.Observe([]byte(`{"cpaUsageMetadata":{"promptTokenCount":10,"thoughtsTokenCount":3}}`))
			if !u.Observe([]byte(`{"usageMetadata":` + tc.tail + `}`)) {
				t.Fatal("missing final usage")
			}
			counts := u.Counts()
			if counts.Get("thoughtsTokenCount").Int() != tc.thoughts || counts.Get("totalTokenCount").Int() != tc.total {
				t.Fatalf("unexpected counts %s", counts.Raw)
			}
		})
	}
}
