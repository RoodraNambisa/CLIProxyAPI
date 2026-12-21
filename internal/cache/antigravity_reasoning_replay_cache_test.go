package cache

import (
	"bytes"
	"testing"
	"time"
)

func TestAntigravityReasoningReplayCacheStoresClonesAndExpires(t *testing.T) {
	ClearAntigravityReasoningReplayCache()
	t.Cleanup(ClearAntigravityReasoningReplayCache)

	item := []byte(`{"type":"thought_signature","thoughtSignature":"0123456789abcdef","contentIndex":1,"partIndex":0}`)
	if !CacheAntigravityReasoningReplayItem("gemini-3-flash", "session-1", item) {
		t.Fatal("CacheAntigravityReasoningReplayItem() = false")
	}
	got, ok := GetAntigravityReasoningReplayItem("gemini-3-flash", "session-1")
	if !ok {
		t.Fatal("GetAntigravityReasoningReplayItem() missed cached item")
	}
	got[0] = '{' + 1
	again, ok := GetAntigravityReasoningReplayItem("gemini-3-flash", "session-1")
	if !ok || bytes.Equal(got, again) {
		t.Fatal("cache returned mutable internal storage")
	}

	key := sessionKeyFor("gemini-3-flash", "session-1")
	window := standalone.antigravity
	window.mu.Lock()
	window.entries[key].Value.(*replayItem[[][]byte]).used = time.Now().Add(-AntigravityReasoningReplayCacheTTL - time.Second)
	window.mu.Unlock()
	if _, ok = GetAntigravityReasoningReplayItem("gemini-3-flash", "session-1"); ok {
		t.Fatal("expired replay entry remained available")
	}
}

func TestAntigravityReasoningReplayCacheRejectsOversizedEntryWithoutReplacingExisting(t *testing.T) {
	ClearAntigravityReasoningReplayCache()
	t.Cleanup(ClearAntigravityReasoningReplayCache)

	valid := []byte(`{"type":"thought_signature","thoughtSignature":"0123456789abcdef","contentIndex":1,"partIndex":0}`)
	if !CacheAntigravityReasoningReplayItem("gemini-3-flash", "session-1", valid) {
		t.Fatal("initial cache store failed")
	}
	oversized := []byte(`{"type":"function_call_part","name":"tool","args":"`)
	oversized = append(oversized, bytes.Repeat([]byte("a"), AntigravityReasoningReplayCacheMaxEntryBytes)...)
	oversized = append(oversized, []byte(`"}`)...)
	if CacheAntigravityReasoningReplayItem("gemini-3-flash", "session-1", oversized) {
		t.Fatal("oversized replay entry was accepted")
	}
	if _, ok := GetAntigravityReasoningReplayItem("gemini-3-flash", "session-1"); !ok {
		t.Fatal("oversized replacement removed the existing entry")
	}
}

func TestAntigravityReasoningReplayCacheEnforcesTotalBytes(t *testing.T) {
	ClearAntigravityReasoningReplayCache()
	t.Cleanup(ClearAntigravityReasoningReplayCache)

	window := standalone.antigravity
	oldest, newest := sessionKeyFor("m", "old"), sessionKeyFor("m", "new")
	window.store(oldest, [][]byte{{1}}, AntigravityReasoningReplayCacheMaxTotalBytes)
	window.store(newest, [][]byte{{2}}, 1)
	_, oldestExists := window.load(oldest)
	_, newestExists := window.load(newest)
	window.mu.Lock()
	totalBytes := window.bytes
	window.mu.Unlock()

	if oldestExists || !newestExists || totalBytes != 1 {
		t.Fatalf("limit enforcement: oldest=%v newest=%v bytes=%d", oldestExists, newestExists, totalBytes)
	}
}
