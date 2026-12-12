package helps

import (
	"slices"
	"sync"

	"github.com/google/uuid"
)

type copilotChatReplayData struct {
	DraftText  string
	Reasoning  [3]string
	Signatures []string
	Arguments  []string
}

const (
	chatReplay      = "chat:"
	responsesReplay = "responses:"
	messagesReplay  = "messages:"
)

type copilotReplayEntry struct {
	Chat               *copilotChatReplayData `json:",omitempty"`
	Output             string                 `json:",omitempty"`
	WireKey            uuid.UUID              `json:",omitzero"`
	Ambiguous          bool                   `json:",omitempty"`
	ArgumentsAmbiguous bool                   `json:",omitempty"`
}

func (entry copilotReplayEntry) size() int {
	n := len(entry.Output) + 128
	if chat := entry.Chat; chat != nil {
		n += len(chat.DraftText)
		for _, s := range chat.Reasoning {
			n += len(s)
		}
		for _, s := range chat.Signatures {
			n += len(s) + 8
		}
		for _, s := range chat.Arguments {
			n += len(s) + 8
		}
	}
	return n
}

func (old copilotReplayEntry) merge(next copilotReplayEntry) copilotReplayEntry {
	old.Ambiguous = old.Ambiguous || next.Ambiguous || old.Output != next.Output || old.WireKey != next.WireKey ||
		(old.Chat == nil) != (next.Chat == nil)
	old.ArgumentsAmbiguous = old.ArgumentsAmbiguous || next.ArgumentsAmbiguous
	if a, b := old.Chat, next.Chat; a != nil && b != nil {
		old.Ambiguous = old.Ambiguous || a.DraftText != b.DraftText || a.Reasoning != b.Reasoning || !slices.Equal(a.Signatures, b.Signatures)
		old.ArgumentsAmbiguous = old.ArgumentsAmbiguous || !slices.Equal(a.Arguments, b.Arguments)
	}
	return old
}

type copilotLocalReplay struct {
	mu    sync.Mutex
	entry copilotReplayEntry
}

func (c *CopilotTurnLinks) lookupReplay(kind string, key uuid.UUID) copilotReplayEntry {
	var entry copilotReplayEntry
	if local, ok := c.replay[kind].Get(key); ok {
		local.mu.Lock()
		entry = local.entry
		local.mu.Unlock()
	}
	if entry.Ambiguous {
		return copilotReplayEntry{}
	}
	return entry
}

func (c *CopilotTurnLinks) rememberReplay(kind string, entry copilotReplayEntry, keys ...uuid.UUID) {
	// Grok's early and terminal aliases share a local entry, including any
	// subsequent conflict.
	var local *copilotLocalReplay
	for _, key := range keys {
		if key == uuid.Nil {
			continue
		}
		if local == nil {
			local = &copilotLocalReplay{entry: entry}
		}
		old := c.replay[kind].GetOrAdd(key, func() *copilotLocalReplay { return local })
		if old != local {
			old.mu.Lock()
			old.entry = old.entry.merge(entry)
			old.mu.Unlock()
		}
	}
}
