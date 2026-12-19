package openai

import (
	"encoding/json"
	"fmt"
	"strings"
	"unsafe"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// The view and all of its substrings are read-only and local to this merge.
// Never store them in conversation history or the tool cache.
func websocketTranscriptView(raw []byte) string {
	return unsafe.String(unsafe.SliceData(raw), len(raw))
}

func mergeResponsesWebsocketInput(raw, previous, output []byte, next gjson.Result) ([]byte, error) {
	existing := gjson.Get(websocketTranscriptView(previous), "input")
	response := gjson.Parse(strings.TrimSpace(websocketTranscriptView(output)))
	merged := websocketInputMerge{calls: make(map[string]struct{})}
	if err := merged.add(dropConsumedWebsocketCompactionTriggers(existing, response)); err != nil {
		return nil, fmt.Errorf("invalid previous response output: %w", err)
	}
	if response.IsArray() {
		if err := merged.add(response.Raw); err != nil {
			return nil, fmt.Errorf("invalid previous response output: %w", err)
		}
	}
	if err := merged.add(next.Raw); err != nil {
		return nil, fmt.Errorf("invalid request input: %w", err)
	}

	// Edit the envelope with a placeholder so even a large tool output is
	// copied only when writing the final request and its detached snapshot.
	envelope, err := sjson.SetRawBytesOptions(raw, "input", []byte("[]"), &sjson.Options{Optimistic: true})
	if err != nil {
		return nil, fmt.Errorf("failed to merge websocket input: %w", err)
	}
	envelope = normalizeResponseTranscriptReplacement(envelope, previous)
	input := gjson.GetBytes(envelope, "input")
	if !input.IsArray() || input.Index <= 0 {
		return nil, fmt.Errorf("failed to merge websocket input: missing input array")
	}
	return merged.render(envelope[:input.Index], envelope[input.Index+len(input.Raw):]), nil
}

type websocketInputIdentity struct {
	kind, id, callID string
}

type websocketInputMerge struct {
	calls   map[string]struct{} // Only merge deduplicates by call ID before checking item IDs.
	ids     map[websocketInputIdentity]struct{}
	parts   []string
	size    int
	dropped bool
}

func (m *websocketInputMerge) add(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return nil
	}
	// GJSON iteration is permissive. Preserve the previous decoder's syntax
	// and type errors without decoding valid arrays into copied RawMessages.
	if raw[0] != '[' || !json.Valid([]byte(raw)) {
		var items []json.RawMessage
		return json.Unmarshal([]byte(raw), &items)
	}
	// Keep contiguous runs, including their original separators. A long
	// array without duplicates needs just one reference regardless of length.
	start, end := 0, 0
	flush := func() {
		if start != 0 {
			m.parts = append(m.parts, raw[start:end])
			m.size += end - start
			start = 0
		}
	}
	gjson.Parse(raw).ForEach(func(_, item gjson.Result) bool {
		if item.IsObject() && m.duplicate(item) {
			flush()
			m.dropped = true
			return true
		}
		if start == 0 {
			start = item.Index
		}
		end = item.Index + len(item.Raw)
		return true
	})
	flush()
	return nil
}

func (m *websocketInputMerge) duplicate(item gjson.Result) bool {
	kind := strings.TrimSpace(item.Get("type").String())
	var callID string
	call := isResponsesToolCallType(kind)
	if call || isResponsesToolCallOutputType(kind) {
		callID = strings.TrimSpace(item.Get("call_id").String())
		if m.calls != nil && callID != "" && call {
			if _, seen := m.calls[callID]; seen {
				return true
			}
			m.calls[callID] = struct{}{}
		}
	}

	id := strings.TrimSpace(item.Get("id").String())
	if id == "" {
		return false
	}
	if kind == "" && strings.TrimSpace(item.Get("role").String()) != "" {
		kind = "message"
	}
	// Distinct tool pairs and item kinds may share IDs before provider repair.
	key := websocketInputIdentity{kind: kind, id: id, callID: callID}
	if _, seen := m.ids[key]; seen {
		return true
	}
	if m.ids == nil {
		m.ids = make(map[websocketInputIdentity]struct{})
	}
	m.ids[key] = struct{}{}
	return false
}

// Write directly into the owned request, without an intermediate JSON array.
func (m *websocketInputMerge) render(prefix, suffix []byte) []byte {
	size := len(prefix) + len(suffix) + 2 + m.size + max(0, len(m.parts)-1)
	out := make([]byte, 0, size)
	out = append(out, prefix...)
	out = append(out, '[')
	for index, part := range m.parts {
		if index > 0 {
			out = append(out, ',')
		}
		out = append(out, part...)
	}
	out = append(out, ']')
	return append(out, suffix...)
}

func dedupeResponsesWebsocketInputItemsByID(payload []byte) []byte {
	input := gjson.Get(websocketTranscriptView(payload), "input")
	if !input.IsArray() {
		return payload
	}
	deduped, err := dedupeInputItemsByID(input.Raw)
	if err != nil || deduped == input.Raw {
		return payload
	}
	updated, errSet := sjson.SetRawBytesOptions(payload, "input", []byte(deduped), &sjson.Options{Optimistic: true})
	if errSet != nil {
		return payload
	}
	return updated
}

func dedupeInputItemsByID(raw string) (string, error) {
	var merged websocketInputMerge
	if err := merged.add(raw); err != nil {
		return "", err
	}
	if len(merged.parts) == 0 {
		return "[]", nil
	}
	if !merged.dropped {
		return raw, nil
	}
	return string(merged.render(nil, nil)), nil
}
