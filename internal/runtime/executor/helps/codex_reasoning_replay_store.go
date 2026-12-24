package helps

import (
	"sort"
	"sync"
	"time"
)

type codexReasoningReplayEntry struct {
	items     [][]byte
	turns     []codexReasoningReplayTurn
	timestamp time.Time
	size      int64
}

type codexReplayHistory struct {
	closed bool
	sync.Mutex
	entries    map[string]codexReasoningReplayEntry
	totalBytes int64
	lastPurge  time.Time
}

func (s CodexReasoningReplayScope) history() *codexReplayHistory {
	if s.store != nil {
		return s.store
	}
	return &standaloneClients.replay
}

func (h *codexReplayHistory) close() {
	h.Lock()
	defer h.Unlock()
	h.closed = true
	h.entries = nil
	h.totalBytes = 0
}

func codexReasoningReplayKey(scope CodexReasoningReplayScope) string {
	if !scope.valid() {
		return ""
	}
	return scope.namespace + "\x00" + scope.modelName + "\x00" + scope.sessionKey
}

func setCodexReasoningReplayItems(scope CodexReasoningReplayScope, items [][]byte) bool {
	key := codexReasoningReplayKey(scope)
	if key == "" {
		return false
	}
	size := codexReplayItemsSize(items)
	if size == 0 || size > CodexReasoningReplayCacheMaxEntryBytes {
		deleteCodexReasoningReplay(scope)
		return false
	}
	cloned := cloneCodexReplayItems(items)
	now := time.Now()
	h := scope.history()
	h.Lock()
	defer h.Unlock()
	if h.closed {
		return false
	}
	h.publishLocked(key, codexReasoningReplayEntry{items: cloned, size: size}, now)
	return true
}

func (h *codexReplayHistory) publishLocked(key string, entry codexReasoningReplayEntry, now time.Time) {
	if h.entries == nil {
		h.entries = make(map[string]codexReasoningReplayEntry)
	}
	if h.lastPurge.IsZero() || now.Sub(h.lastPurge) >= codexReasoningReplayPurgeInterval {
		h.purgeLocked(now)
		h.lastPurge = now
	}
	if previous, ok := h.entries[key]; ok {
		h.totalBytes -= previous.size
	}
	entry.timestamp = now
	h.entries[key] = entry
	h.totalBytes += entry.size
	overEntries := len(h.entries) - CodexReasoningReplayCacheMaxEntries
	overBytes := h.totalBytes - CodexReasoningReplayCacheMaxTotalBytes
	if overEntries > 0 || overBytes > 0 {
		h.evictLocked(overEntries, overBytes)
	}
}

// Published items and turns are immutable. Copy the entry under lock,
// then materialize only the representation selected by the caller.
func (h *codexReplayHistory) lookup(key string) (codexReasoningReplayEntry, bool) {
	if key == "" {
		return codexReasoningReplayEntry{}, false
	}
	now := time.Now()
	h.Lock()
	defer h.Unlock()
	entry, ok := h.entries[key]
	if !ok {
		return codexReasoningReplayEntry{}, false
	}
	if now.Sub(entry.timestamp) > CodexReasoningReplayCacheTTL {
		delete(h.entries, key)
		h.totalBytes -= entry.size
		return codexReasoningReplayEntry{}, false
	}
	entry.timestamp = now
	h.entries[key] = entry
	return entry, true
}

func deleteCodexReasoningReplay(scope CodexReasoningReplayScope) {
	h := scope.history()
	h.Lock()
	key := codexReasoningReplayKey(scope)
	if entry, ok := h.entries[key]; ok {
		h.totalBytes -= entry.size
		delete(h.entries, key)
	}
	h.Unlock()
}

func (h *codexReplayHistory) purgeLocked(now time.Time) {
	for key, entry := range h.entries {
		if now.Sub(entry.timestamp) > CodexReasoningReplayCacheTTL {
			delete(h.entries, key)
			h.totalBytes -= entry.size
		}
	}
}

func (h *codexReplayHistory) evictLocked(count int, bytesToFree int64) {
	type candidate struct {
		key       string
		timestamp time.Time
	}
	candidates := make([]candidate, 0, len(h.entries))
	for key, entry := range h.entries {
		candidates = append(candidates, candidate{key: key, timestamp: entry.timestamp})
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].timestamp.Before(candidates[j].timestamp) })
	if count < 0 {
		count = 0
	}
	if bytesToFree < 0 {
		bytesToFree = 0
	}
	if count > len(candidates) {
		count = len(candidates)
	}
	var freed int64
	for index := 0; index < len(candidates) && (index < count || freed < bytesToFree); index++ {
		entry := h.entries[candidates[index].key]
		freed += entry.size
		h.totalBytes -= entry.size
		delete(h.entries, candidates[index].key)
	}
}
