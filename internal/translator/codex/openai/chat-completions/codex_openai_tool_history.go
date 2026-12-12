package chat_completions

import (
	"strconv"

	"github.com/tidwall/gjson"
)

type codexOpenAIPendingToolCall struct {
	sourceID, callID string
	custom, consumed bool
}

// Missing IDs can only be inferred in the immediate batch. Explicit IDs
// survive intervening messages until consumed or made ambiguous by reuse.
type codexOpenAIToolBatch struct {
	pending  []codexOpenAIPendingToolCall
	counts   map[string]int
	reserved map[string]bool
	delayed  map[string]codexOpenAIPendingToolCall
}

func (b *codexOpenAIToolBatch) end() {
	for _, call := range b.pending {
		if call.consumed || call.sourceID == "" {
			continue
		}
		if b.delayed == nil {
			b.delayed = make(map[string]codexOpenAIPendingToolCall)
		}
		if _, exists := b.delayed[call.sourceID]; exists {
			// An empty entry prevents future delayed results from guessing.
			b.delayed[call.sourceID] = codexOpenAIPendingToolCall{}
		} else {
			b.delayed[call.sourceID] = call
		}
	}
	b.pending, b.counts = nil, nil
}

func (b *codexOpenAIToolBatch) begin(calls, messages []gjson.Result) {
	b.pending = nil
	b.counts = make(map[string]int, len(calls))
	// Reserve IDs from the entire request only when synthesis is needed.
	if b.reserved == nil {
		for _, call := range calls {
			if call.Get("id").String() == "" {
				b.reserved = make(map[string]bool)
				for _, message := range messages {
					message.Get("tool_calls").ForEach(func(_, tool gjson.Result) bool {
						b.reserved[tool.Get("id").String()] = true
						return true
					})
				}
				break
			}
		}
	}
	for _, call := range calls {
		id := call.Get("id").String()
		if id == "" {
			continue
		}
		if kind := call.Get("type").String(); kind == "function" || kind == "custom" {
			b.counts[id]++
			if _, exists := b.delayed[id]; exists {
				b.delayed[id] = codexOpenAIPendingToolCall{}
			}
		}
	}
}

func (b *codexOpenAIToolBatch) add(sourceID string, custom bool, messageIndex, callIndex int) (string, bool) {
	if sourceID != "" && b.counts[sourceID] > 1 {
		return "", false
	}
	id := sourceID
	if id == "" {
		base := "call_missing_" + strconv.Itoa(messageIndex) + "_" + strconv.Itoa(callIndex)
		id = base
		for suffix := 1; b.reserved[id]; suffix++ {
			id = base + "_" + strconv.Itoa(suffix)
		}
		b.reserved[id] = true
	}
	b.pending = append(b.pending, codexOpenAIPendingToolCall{sourceID: sourceID, callID: id, custom: custom})
	return id, true
}

func (b *codexOpenAIToolBatch) consume(sourceID string) (string, bool, bool) {
	if sourceID != "" && b.counts[sourceID] > 1 {
		return "", false, false
	}
	match := -1
	for index := range b.pending {
		call := &b.pending[index]
		if call.consumed || sourceID != "" && sourceID != call.sourceID && sourceID != call.callID {
			continue
		}
		if match >= 0 {
			// Missing result IDs are repaired only when the pending call is unique.
			return "", false, false
		}
		match = index
	}
	if match < 0 {
		if call := b.delayed[sourceID]; call.sourceID != "" {
			delete(b.delayed, sourceID)
			return call.callID, call.custom, true
		}
		return "", false, false
	}
	call := &b.pending[match]
	call.consumed = true
	return call.callID, call.custom, true
}
