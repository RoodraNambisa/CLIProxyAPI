package cache

import (
	"fmt"
	"testing"
)

func BenchmarkReplayAtCapacity(b *testing.B) {
	item := []byte(`{"type":"function_call","call_id":"c","name":"f","arguments":"{}"}`)
	ClearXAIReasoningReplayCache()
	b.Cleanup(ClearXAIReasoningReplayCache)
	for i := range XAIReasoningReplayCacheMaxEntries {
		if !CacheXAIReasoningReplayItem("fixture", fmt.Sprint(i), item) {
			b.Fatal("prefill")
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if !CacheXAIReasoningReplayItem("fixture", fmt.Sprint(i+XAIReasoningReplayCacheMaxEntries), item) {
			b.Fatal("insert")
		}
	}
}
