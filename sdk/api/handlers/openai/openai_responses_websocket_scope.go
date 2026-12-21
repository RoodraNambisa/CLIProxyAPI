package openai

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// A routable response may lack a matching creation or terminal ID. Only a
// confirmed delivery can be used to discard a replay on a later steer.
type responsesWebsocketReference struct {
	id        string
	delivered bool
}

type responsesWebsocketConversation struct {
	scope               helps.CodexRequestScope
	sharedKey           string
	tools               *websocketToolPairState
	lastRequest         []byte
	lastResponseOutput  []byte
	lastResponseID      string
	lastDelivered       bool
	replayReason        core.WSRecoveryReason
	responseAuthID      string
	earlierResponses    []responsesWebsocketReference
	nextEarlier         int
	pinnedAuthID        string
	affinity            *session.BindingSignal
	lastAttemptedAuthID string
	model               string
}

const (
	responsesWebsocketConversationLimit = 32
	responsesWebsocketHistoryBytesLimit = 64 << 20
)

// Conversation histories stay local to a connection. Only committed tool pairs
// may be shared by authenticated callers with the same original thread and kind.
type responsesWebsocketConversations struct {
	pairs         *websocketToolPairRegistry
	states        map[string]*responsesWebsocketConversation
	order         []string
	lastScope     helps.CodexRequestScope
	upstreamScope string
	resume        *interruptedResponse
}

func (states *responsesWebsocketConversations) selectRequest(c *gin.Context, payload []byte, selectedModel ...*string) (*responsesWebsocketConversation, []byte) {
	state, scoped, _ := states.selectTurn(c, payload, selectedModel...)
	return state, scoped
}

func (states *responsesWebsocketConversations) selectTurn(c *gin.Context, payload []byte, selectedModel ...*string) (*responsesWebsocketConversation, []byte, *responsesWebsocketConversation) {
	var headers http.Header
	if c != nil && c.Request != nil {
		headers = c.Request.Header
	}
	previous := websocketParentField(payload).Str
	scope := states.requestScope(payload, headers, previous)
	var warm *responsesWebsocketConversation
	if scope.Kind == "turn" {
		parent := previous
		if strings.HasPrefix(parent, "resp_prewarm_") {
			warmScope := scope
			warmScope.Kind = "prewarm"
			if owner := states.states[warmScope.Key()]; owner != nil && owner.lastResponseID == parent && len(owner.lastRequest) > 0 {
				warm = owner
				payload, _ = sjson.DeleteBytes(payload, "previous_response_id")
				previous = websocketParentField(payload).Str
				payload = helps.InheritCodexWebsocketRouting(payload, owner.lastRequest)
			}
		}
	}
	key := scope.Key()
	if states.states == nil {
		states.states = make(map[string]*responsesWebsocketConversation)
	}
	state := states.states[key]
	if state == nil {
		if len(states.order) >= responsesWebsocketConversationLimit {
			oldKey := states.order[0]
			old := states.states[oldKey]
			states.pairs.release(old.sharedKey, old.tools)
			delete(states.states, oldKey)
			states.order = states.order[1:]
		}
		sharedKey := ""
		if states.pairs != nil && (scope.ThreadID != "" || scope.SessionID != "") {
			sharedKey = websocketToolPairScopeKey(c, key)
		}
		state = &responsesWebsocketConversation{scope: scope, sharedKey: sharedKey, lastResponseOutput: []byte("[]")}
		states.states[key] = state
		states.order = append(states.order, key)
	}
	if state.tools == nil {
		state.tools = states.pairs.acquire(state.sharedKey)
	}
	resuming := states.resume != nil && previous == states.resume.id
	modelField := gjson.GetBytes(payload, "model")
	model := modelField.String()
	if model == "" && !(resuming && modelField.Exists()) {
		if resuming && states.resume.scope == key {
			model = states.resume.model
		} else if warm != nil {
			model = warm.model
		} else {
			model = gjson.GetBytes(state.lastRequest, "model").String()
		}
		if model == "" {
			model = state.model
		}
		if model == "" && scope.Kind == "turn" {
			warmScope := scope
			warmScope.Kind = "prewarm"
			if sibling := states.states[warmScope.Key()]; sibling != nil {
				model = sibling.model
			}
		}
		if model != "" {
			payload, _ = sjson.SetBytes(payload, "model", model)
		}
	}
	if len(selectedModel) > 0 && selectedModel[0] != nil {
		*selectedModel[0] = model
	}
	states.lastScope = scope
	// An interrupted append must never borrow routing from the older successful request.
	if !resuming && warm == nil && len(state.lastRequest) > 0 && (gjson.GetBytes(payload, "type").Str == wsRequestTypeAppend || state.ownsResponse(previous)) {
		payload = helps.InheritCodexWebsocketRouting(payload, state.lastRequest)
	}
	return state, carryResponsesWebsocketScope(payload, headers, scope), warm
}

func (states *responsesWebsocketConversations) responseOwner(responseID string) *responsesWebsocketConversation {
	if responseID == "" {
		return nil
	}
	var owner *responsesWebsocketConversation
	// This only selects defaults for omitted scope fields. Route planning still
	// verifies the model, live credential instance and connection generation.
	if states.resume != nil && states.resume.id == responseID {
		owner = states.states[states.resume.scope]
	}
	for _, candidate := range states.states {
		if !candidate.ownsResponse(responseID) {
			continue
		}
		if owner != nil {
			return nil
		}
		owner = candidate
	}
	return owner
}

func (states *responsesWebsocketConversations) requestScope(payload []byte, headers http.Header, parentID string) helps.CodexRequestScope {
	explicit := helps.SnapshotCodexRequestScope(payload)
	baseline := helps.SnapshotCodexRequestScope(nil, headers)
	fallback := states.lastScope
	if fallback.Kind == "" {
		fallback = baseline
	}
	metadata := gjson.GetBytes(payload, "client_metadata")
	turn := metadata.Get("x-codex-turn-metadata")
	if turn.Type == gjson.String {
		turn = gjson.Parse(turn.Str)
	}
	generate := gjson.GetBytes(payload, "generate")
	hasKind := strings.TrimSpace(turn.Get("request_kind").String()) != "" || strings.TrimSpace(metadata.Get("request_kind").String()) != "" || (generate.Exists() && !generate.Bool())
	owner := states.responseOwner(parentID)
	compatibleOwner := owner != nil && (explicit.ThreadID == "" || explicit.ThreadID == owner.scope.ThreadID) && (explicit.SessionID == "" || explicit.SessionID == owner.scope.SessionID)
	if compatibleOwner {
		fallback = owner.scope
	}
	scope := explicit
	if scope.ThreadID == "" && (scope.SessionID == "" || scope.SessionID == fallback.SessionID) {
		scope.ThreadID = fallback.ThreadID
	}
	if scope.ThreadID == "" {
		scope.ThreadID = baseline.ThreadID
	}
	if scope.SessionID == "" {
		if scope.ThreadID == fallback.ThreadID {
			scope.SessionID = fallback.SessionID
		} else {
			scope.SessionID = baseline.SessionID
		}
	}
	if !hasKind {
		switch {
		case compatibleOwner && owner.scope.Kind != "prewarm":
			scope.Kind = owner.scope.Kind
		case gjson.GetBytes(payload, "type").Str == wsRequestTypeAppend && fallback.Kind != "prewarm":
			scope.Kind = fallback.Kind
		case len(states.states) == 0:
			scope.Kind = baseline.Kind
		}
	}
	return scope
}

// Carry only resolved protocol scope fields when a continuation omits them.
// This prevents the executor from falling back to stale handshake metadata.
func carryResponsesWebsocketScope(payload []byte, headers http.Header, scope helps.CodexRequestScope) []byte {
	seen := helps.SnapshotCodexRequestScope(payload, headers)
	if seen == scope {
		return payload
	}
	metadata := gjson.GetBytes(payload, "client_metadata")
	if metadata.Exists() && !metadata.IsObject() {
		return payload
	}
	turn := metadata.Get("x-codex-turn-metadata")
	raw := []byte(`{}`)
	if turn.Type == gjson.String {
		raw = []byte(turn.Str)
	} else if turn.Exists() {
		raw = []byte(turn.Raw)
	}
	if !gjson.ValidBytes(raw) || !gjson.ParseBytes(raw).IsObject() {
		return payload
	}
	for _, field := range []struct{ name, from, to string }{{"thread_id", seen.ThreadID, scope.ThreadID}, {"session_id", seen.SessionID, scope.SessionID}, {"request_kind", seen.Kind, scope.Kind}} {
		if field.from != field.to && field.to != "" {
			raw, _ = sjson.SetBytes(raw, field.name, field.to)
		}
	}
	if turn.IsObject() {
		payload, _ = sjson.SetRawBytes(payload, "client_metadata.x-codex-turn-metadata", raw)
	} else {
		payload, _ = sjson.SetBytes(payload, "client_metadata.x-codex-turn-metadata", string(raw))
	}
	return payload
}

// Bound histories retained while one socket alternates between background and
// user threads. Eviction requires a full replay instead of borrowing another scope.
func (states *responsesWebsocketConversations) trimHistory(current *responsesWebsocketConversation, limit int) {
	states.trimToolPairs(current, limit)
	total := 0
	for _, state := range states.states {
		total += len(state.lastRequest) + len(state.lastResponseOutput)
	}
	for _, key := range states.order {
		if total <= limit {
			return
		}
		state := states.states[key]
		if state == current {
			continue
		}
		total -= len(state.lastRequest) + len(state.lastResponseOutput)
		state.lastRequest, state.lastResponseOutput, state.lastResponseID, state.pinnedAuthID = nil, nil, "", ""
		state.affinity = nil
		state.resetReferences()
	}
}

func (states *responsesWebsocketConversations) close() {
	for _, state := range states.states {
		states.pairs.release(state.sharedKey, state.tools)
	}
	states.states = nil
	states.order = nil
	states.resume = nil
}

func (state *responsesWebsocketConversation) modelChanged(payload []byte) bool {
	previous := strings.TrimSpace(gjson.GetBytes(state.lastRequest, "model").String())
	current := strings.TrimSpace(gjson.GetBytes(payload, "model").String())
	return previous != "" && current != "" && previous != current
}

// A small connection-local window lets callers fork a recent response without
// retaining its request or output. Unknown/expired references require full input.
const websocketResponseWindow = 32

// Release only the routing hint. The previous response owner is still
// needed to decide whether a continuation can safely replay on a new route.
func (s *responsesWebsocketConversation) releaseUnboundPin() bool {
	if s == nil || !s.affinity.Revoked() {
		return false
	}
	s.pinnedAuthID, s.affinity = "", nil
	return true
}

func (s *responsesWebsocketConversation) ownsResponse(id string) bool {
	owned, _ := s.responseReference(id)
	return owned
}

func (s *responsesWebsocketConversation) responseReference(id string) (owned, delivered bool) {
	if id == "" {
		return false, false
	}
	if id == s.lastResponseID {
		return true, s.lastDelivered
	}
	// Peers can reuse an ID. Only the newest reference can prove delivery.
	for i := len(s.earlierResponses) - 1; i >= 0; i-- {
		ref := s.earlierResponses[(s.nextEarlier+i)%websocketResponseWindow]
		if ref.id == id {
			return true, ref.delivered
		}
	}
	return false, false
}

func (s *responsesWebsocketConversation) resetReferences() {
	s.earlierResponses = nil
	s.lastDelivered = false
	s.nextEarlier = 0
	s.responseAuthID = ""
}

func (s *responsesWebsocketConversation) advanceReferences(authID, model string, sameConnection bool) {
	if !sameConnection || authID == "" || s.responseAuthID != authID || s.model != model {
		s.resetReferences()
	} else if id := s.lastResponseID; id != "" && len(id) <= 512 {
		ref := responsesWebsocketReference{id: id, delivered: s.lastDelivered}
		if len(s.earlierResponses) < websocketResponseWindow {
			s.earlierResponses = append(s.earlierResponses, ref)
		} else {
			s.earlierResponses[s.nextEarlier] = ref
			s.nextEarlier = (s.nextEarlier + 1) % websocketResponseWindow
		}
	}
	s.lastDelivered = false
	s.responseAuthID = authID
}
