package cache

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"testing"
	"time"
)

func validXAIEncryptedContent(seed byte) string {
	raw := make([]byte, 256)
	for i := range raw {
		raw[i] = byte(i) ^ seed
	}
	return base64.RawStdEncoding.EncodeToString(raw)
}

func xaiReasoningItem(seed byte) []byte {
	return []byte(fmt.Sprintf(`{"type":"reasoning","encrypted_content":%q}`, validXAIEncryptedContent(seed)))
}

func TestXAIReasoningReplayCacheStoresClonesAndExpires(t *testing.T) {
	ClearXAIReasoningReplayCache()
	t.Cleanup(ClearXAIReasoningReplayCache)

	item := xaiReasoningItem(1)
	if !CacheXAIReasoningReplayItem("grok-4", "session-1", item) {
		t.Fatal("CacheXAIReasoningReplayItem() = false")
	}
	got, ok := GetXAIReasoningReplayItem("grok-4", "session-1")
	if !ok || len(got) == 0 {
		t.Fatal("GetXAIReasoningReplayItem() missed cached item")
	}
	got[0] = 'x'
	again, ok := GetXAIReasoningReplayItem("grok-4", "session-1")
	if !ok || len(again) == 0 || again[0] == 'x' {
		t.Fatal("cached item was not cloned")
	}

	key := sessionKeyFor("grok-4", "session-1")
	window := standalone.xai
	window.mu.Lock()
	window.entries[key].Value.(*replayItem[[][]byte]).used = time.Now().Add(-XAIReasoningReplayCacheTTL - time.Second)
	window.mu.Unlock()
	if _, ok = GetXAIReasoningReplayItem("grok-4", "session-1"); ok {
		t.Fatal("expired replay entry remained available")
	}
}

func TestXAIReasoningReplayCacheEvictsOldestAtCapacity(t *testing.T) {
	ClearXAIReasoningReplayCache()
	t.Cleanup(ClearXAIReasoningReplayCache)

	window := standalone.xai
	for i := range XAIReasoningReplayCacheMaxEntries + 1 {
		window.store(sessionKeyFor("m", fmt.Sprint(i)), [][]byte{{1}}, 1)
	}
	_, oldestExists := window.load(sessionKeyFor("m", "0"))
	_, newestExists := window.load(sessionKeyFor("m", fmt.Sprint(XAIReasoningReplayCacheMaxEntries)))
	window.mu.Lock()
	size := len(window.entries)
	window.mu.Unlock()

	if oldestExists || !newestExists || size != XAIReasoningReplayCacheMaxEntries {
		t.Fatalf("eviction oldest=%v newest=%v size=%d", oldestExists, newestExists, size)
	}
}

func TestXAIReasoningReplayCacheRejectsOversizedEntryWithoutReplacingExisting(t *testing.T) {
	ClearXAIReasoningReplayCache()
	t.Cleanup(ClearXAIReasoningReplayCache)

	if !CacheXAIReasoningReplayItem("grok-4", "session-1", xaiReasoningItem(2)) {
		t.Fatal("initial CacheXAIReasoningReplayItem() = false")
	}
	oversized := []byte(`{"type":"function_call","call_id":"c","name":"f","arguments":"`)
	oversized = append(oversized, bytes.Repeat([]byte("a"), XAIReasoningReplayCacheMaxEntryBytes)...)
	oversized = append(oversized, []byte(`"}`)...)
	if CacheXAIReasoningReplayItem("grok-4", "session-1", oversized) {
		t.Fatal("oversized replay entry was accepted")
	}
	if _, ok := GetXAIReasoningReplayItem("grok-4", "session-1"); !ok {
		t.Fatal("oversized replacement removed the existing entry")
	}
}

func TestXAIReasoningReplayCacheEnforcesTotalBytes(t *testing.T) {
	ClearXAIReasoningReplayCache()
	t.Cleanup(ClearXAIReasoningReplayCache)

	window := standalone.xai
	oldest, newest := sessionKeyFor("m", "old"), sessionKeyFor("m", "new")
	window.store(oldest, [][]byte{{1}}, XAIReasoningReplayCacheMaxTotalBytes)
	window.store(newest, [][]byte{{2}}, 1)
	_, oldestExists := window.load(oldest)
	_, newestExists := window.load(newest)
	window.mu.Lock()
	totalBytes := window.bytes
	window.mu.Unlock()

	if oldestExists || !newestExists || totalBytes != 1 {
		t.Fatalf("total limit oldest=%v newest=%v bytes=%d", oldestExists, newestExists, totalBytes)
	}
}
