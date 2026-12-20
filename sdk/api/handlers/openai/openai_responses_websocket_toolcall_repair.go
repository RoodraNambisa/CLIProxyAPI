package openai

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const websocketToolPairStateMaxEntries = 256

var defaultWebsocketToolPairStates = newWebsocketToolPairStateRegistry()
var defaultWebsocketToolPairRefs = newWebsocketToolPairRefCounter()
var websocketToolPairLifecycleMu sync.Mutex

type websocketToolPairState struct {
	mu          sync.RWMutex
	outputs     map[string]json.RawMessage
	outputOrder []string
	calls       map[string]json.RawMessage
	callOrder   []string
	deliveries  map[*websocketToolPairState]chan struct{}
}

type websocketToolPairStateRegistry struct {
	mu     sync.Mutex
	states map[string]*websocketToolPairState
}

type websocketToolPairRefCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

func newWebsocketToolPairState() *websocketToolPairState {
	return &websocketToolPairState{
		outputs: make(map[string]json.RawMessage),
		calls:   make(map[string]json.RawMessage),
	}
}

func newWebsocketToolPairStateRegistry() *websocketToolPairStateRegistry {
	return &websocketToolPairStateRegistry{states: make(map[string]*websocketToolPairState)}
}

func newWebsocketToolPairRefCounter() *websocketToolPairRefCounter {
	return &websocketToolPairRefCounter{counts: make(map[string]int)}
}

func (r *websocketToolPairStateRegistry) getOrCreate(sessionKey string) *websocketToolPairState {
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey == "" || r == nil {
		return newWebsocketToolPairState()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if state, ok := r.states[sessionKey]; ok && state != nil {
		return state
	}
	state := newWebsocketToolPairState()
	r.states[sessionKey] = state
	return state
}

func (r *websocketToolPairStateRegistry) delete(sessionKey string) {
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey == "" || r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.states, sessionKey)
}

func (c *websocketToolPairRefCounter) acquire(sessionKey string) {
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey == "" || c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counts[sessionKey]++
}

func (c *websocketToolPairRefCounter) release(sessionKey string) bool {
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey == "" || c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	count := c.counts[sessionKey]
	if count <= 1 {
		delete(c.counts, sessionKey)
		return true
	}
	c.counts[sessionKey] = count - 1
	return false
}

func (s *websocketToolPairState) recordOutput(callID string, item json.RawMessage) {
	s.recordItem(callID, websocketTranscriptView(item), false)
}

func (s *websocketToolPairState) recordCall(callID string, item json.RawMessage) {
	s.recordItem(callID, websocketTranscriptView(item), true)
}

func (s *websocketToolPairState) recordItem(callID, raw string, call bool) {
	callID = strings.TrimSpace(callID)
	if s == nil || callID == "" || raw == "" {
		return
	}
	// Both the ID and item can borrow an entire request. Detach them once
	// before publication, including when staging a turn for a later commit.
	callID = strings.Clone(callID)
	item := json.RawMessage(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	if call {
		recordWebsocketToolPairItem(s.calls, &s.callOrder, callID, item)
	} else {
		recordWebsocketToolPairItem(s.outputs, &s.outputOrder, callID, item)
	}
}

func (s *websocketToolPairState) getOutput(callID string) (json.RawMessage, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.outputs[strings.TrimSpace(callID)]
	if !ok || len(item) == 0 {
		return nil, false
	}
	return append(json.RawMessage(nil), item...), true
}

func (s *websocketToolPairState) getCall(callID string) (json.RawMessage, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.calls[strings.TrimSpace(callID)]
	if !ok || len(item) == 0 {
		return nil, false
	}
	return append(json.RawMessage(nil), item...), true
}

// The caller holds the lock and supplies an owned, immutable item. A commit
// can publish the staged item directly, even while another turn reads it.
func recordWebsocketToolPairItem(store map[string]json.RawMessage, order *[]string, callID string, item json.RawMessage) {
	callID = strings.TrimSpace(callID)
	if callID == "" || store == nil || order == nil || len(item) == 0 {
		return
	}
	if _, exists := store[callID]; !exists {
		*order = append(*order, callID)
	}
	store[callID] = item
	for len(*order) > websocketToolPairStateMaxEntries {
		evict := (*order)[0]
		*order = (*order)[1:]
		delete(store, evict)
	}
}

func websocketDownstreamSessionKey(req *http.Request) string {
	if req == nil {
		return ""
	}
	if requestID := strings.TrimSpace(req.Header.Get("X-Client-Request-Id")); requestID != "" {
		return requestID
	}
	if raw := strings.TrimSpace(req.Header.Get("X-Codex-Turn-Metadata")); raw != "" {
		if sessionID := strings.TrimSpace(gjson.Get(raw, "session_id").String()); sessionID != "" {
			return sessionID
		}
	}
	if sessionID := strings.TrimSpace(req.Header.Get("Session-Id")); sessionID != "" {
		return sessionID
	}
	if sessionID := strings.TrimSpace(req.Header.Get("Session_id")); sessionID != "" {
		return sessionID
	}
	return ""
}

func acquireResponsesWebsocketToolPairState(sessionKey string) *websocketToolPairState {
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey == "" {
		return newWebsocketToolPairState()
	}
	websocketToolPairLifecycleMu.Lock()
	defer websocketToolPairLifecycleMu.Unlock()
	defaultWebsocketToolPairRefs.acquire(sessionKey)
	return defaultWebsocketToolPairStates.getOrCreate(sessionKey)
}

func releaseResponsesWebsocketToolPairState(sessionKey string) {
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey == "" {
		return
	}
	websocketToolPairLifecycleMu.Lock()
	defer websocketToolPairLifecycleMu.Unlock()
	if !defaultWebsocketToolPairRefs.release(sessionKey) {
		return
	}
	defaultWebsocketToolPairStates.delete(sessionKey)
}

// websocketToolPairScopeKey uses trusted authentication context, never a client
// supplied identity header, to separate overlapping caller session identifiers.
func websocketToolPairScopeKey(c *gin.Context, sessionKey string) string {
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey == "" || c == nil || strings.TrimSpace(c.GetString("apiKey")) == "" {
		return ""
	}
	metadata, _ := c.Get("accessMetadata")
	raw, err := json.Marshal([]any{c.GetString("accessProvider"), c.GetString("apiKey"), metadata, sessionKey})
	if err != nil {
		// A private, unshared state is preferable to merging unknown principals.
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func repairResponsesWebsocketToolCalls(state *websocketToolPairState, payload []byte) []byte {
	return repairResponsesWebsocketToolCallsWithRecording(state, payload, true)
}

func repairResponsesWebsocketToolCallsWithRecording(state *websocketToolPairState, payload []byte, record bool) []byte {
	if state == nil {
		return payload
	}
	var target *websocketToolPairState
	if record {
		target = state
	}
	return repairWebsocketToolInput(context.Background(), state, target, payload)
}

func repairWebsocketToolInput(ctx context.Context, state, target *websocketToolPairState, payload []byte) []byte {
	raw := websocketTranscriptView(payload)
	if !shouldRepairResponsesWebsocketToolCalls(raw) || !gjson.ValidBytes(payload) {
		return payload
	}
	// Select the effective array in source order and write back to that exact
	// range. An invalid earlier input must not seed the cache.
	var input gjson.Result
	var incremental bool
	gjson.Parse(raw).ForEach(func(key, value gjson.Result) bool {
		switch {
		case strings.EqualFold(key.Str, "input"):
			input = value
			return value.IsArray() || value.Type == gjson.Null
		case strings.EqualFold(key.Str, "previous_response_id"):
			incremental = strings.TrimSpace(value.String()) != ""
		}
		return true
	})
	if !input.IsArray() {
		return payload
	}
	repaired := repairWebsocketToolItems(ctx, state, target, input, incremental)
	if repaired == nil {
		return payload
	}
	return repaired.render(payload[:input.Index], payload[input.Index+len(input.Raw):])
}

func shouldRepairResponsesWebsocketToolCalls(inputRaw string) bool {
	return strings.Contains(inputRaw, "function_call") ||
		strings.Contains(inputRaw, "custom_tool_call") || strings.Contains(inputRaw, `\u`)
}

func repairResponsesToolCallsArray(state *websocketToolPairState, rawArray string, allowOrphanOutputs bool) (string, error) {
	return repairResponsesToolCallsArrayWithRecording(state, rawArray, allowOrphanOutputs, true)
}

func repairResponsesToolCallsArrayWithRecording(state *websocketToolPairState, rawArray string, allowOrphanOutputs, record bool) (string, error) {
	rawArray = strings.TrimSpace(rawArray)
	if rawArray == "" || rawArray == "null" {
		return "[]", nil
	}
	if rawArray[0] != '[' || !json.Valid([]byte(rawArray)) {
		var items []json.RawMessage
		return "", json.Unmarshal([]byte(rawArray), &items)
	}
	var target *websocketToolPairState
	if record {
		target = state
	}
	repaired := repairWebsocketToolItems(context.Background(), state, target, gjson.Parse(rawArray), allowOrphanOutputs)
	if repaired == nil {
		return rawArray, nil
	}
	return string(repaired.render(nil, nil)), nil
}

// Scan each item once. All raw strings stay local to this request, except
// for the detached tool pairs recorded in target. Only edits need a render.
func repairWebsocketToolItems(ctx context.Context, state, target *websocketToolPairState, input gjson.Result, incremental bool) *websocketInputMerge {
	type repairItem struct {
		raw, id string
		call    bool
		cached  json.RawMessage
	}
	var items []repairItem
	calls, outputs := make(map[string]bool), make(map[string]bool)
	changed := false
	input.ForEach(func(_, item gjson.Result) bool {
		kind := strings.TrimSpace(item.Get("type").Str)
		entry := repairItem{raw: item.Raw, call: isResponsesToolCallType(kind)}
		if entry.call || isResponsesToolCallOutputType(kind) {
			entry.id = strings.TrimSpace(item.Get("call_id").String())
			switch {
			case entry.id == "":
				// Heartbeats and delegation can be standalone named results.
				if kind != "function_call_output" || strings.TrimSpace(item.Get("name").Str) == "" {
					changed = true
					return true
				}
			case entry.call:
				calls[entry.id] = true
			default:
				outputs[entry.id] = true
			}
		}
		items = append(items, entry)
		return true
	})

	// Resolve missing partners against one atomic view. Published entries
	// are immutable, so only the matches need to survive the read lock.
	if !incremental {
		if state == nil {
			state = newWebsocketToolPairState()
		}
		state.lockForRepair(ctx, calls, outputs)
		for i := range items {
			entry := &items[i]
			if entry.id == "" || (calls[entry.id] && outputs[entry.id]) {
				continue
			}
			changed = true
			if entry.call {
				entry.cached = state.outputs[entry.id]
				outputs[entry.id] = len(entry.cached) != 0
			} else {
				entry.cached = state.calls[entry.id]
				calls[entry.id] = len(entry.cached) != 0
			}
			if len(entry.cached) == 0 {
				entry.raw = ""
			}
		}
		state.mu.RUnlock()
	}

	var repaired *websocketInputMerge
	if changed {
		repaired = &websocketInputMerge{}
	}
	keep := func(id, raw string, call bool) {
		if repaired != nil {
			repaired.addPart(raw)
		}
		if id != "" && target != nil {
			target.recordItem(id, raw, call)
		}
	}
	for _, item := range items {
		if item.raw == "" {
			continue
		}
		if !item.call && item.cached != nil {
			keep(item.id, websocketTranscriptView(item.cached), true)
		}
		keep(item.id, item.raw, item.call)
		if item.call && item.cached != nil {
			keep(item.id, websocketTranscriptView(item.cached), false)
		}
	}
	return repaired
}

type responsesWebsocketToolCacheTurn struct {
	socket     *responsesSocket
	target     *websocketToolPairState
	pending    *websocketToolPairState
	succeeded  bool
	shared     bool
	delivering bool
	responseID string
}

func newResponsesWebsocketToolCacheTurn(state *websocketToolPairState) *responsesWebsocketToolCacheTurn {
	return &responsesWebsocketToolCacheTurn{target: state, pending: newWebsocketToolPairState()}
}

func (t *responsesWebsocketToolCacheTurn) repairRequest(ctx context.Context, payload []byte) []byte {
	return repairWebsocketToolInput(ctx, t.target, t.pending, payload)
}

func (t *responsesWebsocketToolCacheTurn) recordResponse(payload []byte) {
	if t == nil {
		return
	}
	raw := websocketTranscriptView(payload)
	event := gjson.Get(raw, "type").Str
	if responsesWebsocketCompletionEvent(event) {
		t.responseID = strings.Clone(gjson.Get(raw, "response.id").Str)
	} else if event != "response.output_item.done" {
		return
	}
	t.endDelivery()
	// ResponsesStreamChunks has validated this frame. Reuse its event type
	// and scan only the item field, never the full JSON document again.
	recordWebsocketResponseCalls(t.pending, raw, event)
}

func (t *responsesWebsocketToolCacheTurn) commit() {
	if t == nil || t.target == nil || !t.succeeded {
		return
	}
	t.target.mu.Lock()
	defer t.target.mu.Unlock()
	for _, key := range t.pending.callOrder {
		recordWebsocketToolPairItem(t.target.calls, &t.target.callOrder, key, t.pending.calls[key])
	}
	for _, key := range t.pending.outputOrder {
		recordWebsocketToolPairItem(t.target.outputs, &t.target.outputOrder, key, t.pending.outputs[key])
	}
	t.succeeded = false
}

func recordResponsesWebsocketToolCallsFromPayload(state *websocketToolPairState, payload []byte) {
	if state == nil || !gjson.ValidBytes(payload) {
		return
	}
	raw := websocketTranscriptView(payload)
	recordWebsocketResponseCalls(state, raw, strings.TrimSpace(gjson.Get(raw, "type").Str))
}

func recordWebsocketResponseCalls(state *websocketToolPairState, raw, event string) {
	record := func(item gjson.Result) {
		if isResponsesToolCallType(item.Get("type").Str) && isCompleteResponsesWebsocketToolCall(item) {
			state.recordItem(item.Get("call_id").Str, responsesWebsocketReplaySanitizedItem(item.Raw), true)
		}
	}
	switch event {
	case wsEventTypeCompleted, wsEventTypeDone:
		if output := gjson.Get(raw, "response.output"); output.IsArray() {
			output.ForEach(func(_, item gjson.Result) bool {
				record(item)
				return true
			})
		}
	case "response.output_item.added", "response.output_item.done":
		record(gjson.Get(raw, "item"))
	}
}

func isResponsesToolCallType(itemType string) bool {
	switch strings.TrimSpace(itemType) {
	case "function_call", "custom_tool_call":
		return true
	default:
		return false
	}
}

func isResponsesToolCallOutputType(itemType string) bool {
	switch strings.TrimSpace(itemType) {
	case "function_call_output", "custom_tool_call_output":
		return true
	default:
		return false
	}
}
