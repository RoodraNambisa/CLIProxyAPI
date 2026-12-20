// Package executor provides runtime execution capabilities for various AI service providers.
// This file implements an xAI executor that uses the Responses API WebSocket transport.
package executor

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var errXAIWebsocketSessionTerminated = errors.New("xai websockets executor: session terminated")

func enqueueXAIWebsocketTerminalChunk(ctx context.Context, out chan cliproxyexecutor.StreamChunk, chunk cliproxyexecutor.StreamChunk) bool {
	if ctx == nil {
		out <- chunk
		return true
	}
	select {
	case out <- chunk:
		return true
	case <-ctx.Done():
		return false
	}
}

func discardXAIWebsocketStreamChunks(ch <-chan cliproxyexecutor.StreamChunk) {
	if ch == nil {
		return
	}
	go func() {
		for range ch {
		}
	}()
}

// XAIWebsocketsExecutor executes xAI Responses requests using a WebSocket transport.
type XAIWebsocketsExecutor struct {
	*XAIExecutor

	store   *codexWebsocketSessionStore
	idStore *xaiWebsocketIDStateStore
}

var _ cliproxyauth.AuthExecutionSessionCloser = (*XAIWebsocketsExecutor)(nil)
var _ cliproxyauth.AuthInstanceExecutionSessionCloser = (*XAIWebsocketsExecutor)(nil)

var globalXAIWebsocketSessionStore = &codexWebsocketSessionStore{
	sessions: make(map[string]*codexWebsocketSession),
}

const xaiWebsocketIDStateIdleTTL = 24 * time.Hour

var globalXAIWebsocketIDStates = &xaiWebsocketIDStateStore{}

func selectedAuthInstanceRetired(opts cliproxyexecutor.Options) bool {
	if len(opts.Metadata) == 0 {
		return false
	}
	state, _ := opts.Metadata[cliproxyexecutor.SelectedAuthInstanceRetirementMetadataKey].(cliproxyexecutor.AuthInstanceRetirement)
	return state != nil && state.Retired()
}

func xaiAuthExecutionCurrent(auth *cliproxyauth.Auth) bool {
	return auth == nil || !auth.RuntimeInstanceRetired()
}

func writeCurrentXAIWebsocketMessage(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, conn *websocket.Conn, payload []byte) error {
	if (ctx != nil && ctx.Err() != nil) || !xaiAuthExecutionCurrent(auth) {
		return errXAIWebsocketSessionTerminated
	}
	return helps.ObserveUpstreamWebsocketWrite(ctx, writeCodexWebsocketMessage(sess, conn, payload))
}

type xaiWebsocketIDStateStore struct {
	mu       sync.Mutex
	sessions map[string]*xaiWebsocketIDState
	idle     list.List // Only idle, reusable states, oldest release first.
	timer    *time.Timer
}

type xaiWebsocketIDState struct {
	turn                 chan struct{} // Serializes a transcript across independent transports.
	mu                   sync.Mutex
	downstreamToUpstream map[string]string
	sequence             int
	transcriptInput      []json.RawMessage
	responses            []xaiWebsocketReference

	// Protected by the store mutex, including while a turn is queued.
	sessionID  string
	persistent bool
	inFlight   int
	idleSince  time.Time
	idleElem   *list.Element
}

type xaiWebsocketReference struct {
	id         string
	generation uint64
}

// Match the Responses handler's current response plus 32 earlier references.
// A mapping created while streaming is not proof of a completed response.
func (s *xaiWebsocketIDState) rememberResponse(id string, generation uint64) {
	if id == "" || len(id) > 512 || generation == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.responses) == 33 {
		s.responses = s.responses[:copy(s.responses, s.responses[1:])]
	}
	s.responses = append(s.responses, xaiWebsocketReference{strings.Clone(id), generation})
}

func (s *xaiWebsocketIDState) responseGeneration(id string) uint64 {
	if s == nil || id == "" {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.responses) - 1; i >= 0; i-- {
		if s.responses[i].id == id {
			return s.responses[i].generation
		}
	}
	return 0
}

type xaiWebsocketRequestIDMapper struct {
	state                *xaiWebsocketIDState
	downstreamPreviousID string
	upstreamPreviousID   string
	upstreamResponseID   string
	downstreamResponseID string
}

func NewXAIWebsocketsExecutor(cfg *config.Config) *XAIWebsocketsExecutor {
	return &XAIWebsocketsExecutor{
		XAIExecutor: NewXAIExecutor(cfg),
		store:       globalXAIWebsocketSessionStore,
		idStore:     globalXAIWebsocketIDStates,
	}
}

func (s *xaiWebsocketIDStateStore) unlinkIdleLocked(state *xaiWebsocketIDState) {
	if state.idleElem == nil {
		return
	}
	s.idle.Remove(state.idleElem)
	state.idleElem = nil
	if s.idle.Len() == 0 && s.timer != nil && s.timer.Stop() {
		s.timer = nil
	}
}

func (s *xaiWebsocketIDStateStore) removeLocked(sessionID string) {
	if state := s.sessions[sessionID]; state != nil {
		s.unlinkIdleLocked(state)
		delete(s.sessions, sessionID)
	}
}

// One timer per store follows the oldest idle state. No worker is needed when
// the store is empty or all its sessions have active turns.
func (s *xaiWebsocketIDStateStore) expireIdle() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.timer = nil
	for s.idle.Len() != 0 {
		state := s.idle.Front().Value.(*xaiWebsocketIDState)
		if remaining := xaiWebsocketIDStateIdleTTL - time.Since(state.idleSince); remaining > 0 {
			s.timer = time.AfterFunc(remaining, s.expireIdle)
			return
		}
		s.removeLocked(state.sessionID)
	}
}

func (s *xaiWebsocketIDStateStore) acquire(sessionID string, persistent bool) *xaiWebsocketIDState {
	if sessionID == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acquireLocked(sessionID, persistent)
}

func (s *xaiWebsocketIDStateStore) acquireLocked(sessionID string, persistent bool) *xaiWebsocketIDState {
	if s.sessions == nil {
		s.sessions = make(map[string]*xaiWebsocketIDState)
	}
	state := s.sessions[sessionID]
	if state != nil && state.idleElem != nil {
		s.unlinkIdleLocked(state)
		// The expiry callback may still be waiting for this lock.
		if time.Since(state.idleSince) >= xaiWebsocketIDStateIdleTTL {
			state = nil
		}
	}
	if state == nil {
		state = &xaiWebsocketIDState{}
		s.sessions[sessionID] = state
	}
	if state.turn == nil {
		state.turn = make(chan struct{}, 1)
	}
	state.sessionID = sessionID
	state.persistent = state.persistent || persistent
	state.inFlight++
	return state
}

func (s *xaiWebsocketIDStateStore) release(state *xaiWebsocketIDState) {
	if state == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	state.inFlight--
	if state.inFlight != 0 || s.sessions[state.sessionID] != state {
		return
	}
	if !state.persistent {
		delete(s.sessions, state.sessionID)
		return
	}
	state.idleSince = time.Now()
	state.idleElem = s.idle.PushBack(state)
	if s.timer == nil {
		s.timer = time.AfterFunc(xaiWebsocketIDStateIdleTTL, s.expireIdle)
	}
}

func (e *XAIWebsocketsExecutor) sessionStores() (*codexWebsocketSessionStore, *xaiWebsocketIDStateStore) {
	store, ids := e.store, e.idStore
	if store == nil {
		store = globalXAIWebsocketSessionStore
	}
	if ids == nil {
		ids = globalXAIWebsocketIDStates
	}
	return store, ids
}

func (e *XAIWebsocketsExecutor) requiresConnection(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) bool {
	turn := cliproxyexecutor.WebsocketTurnFromContext(ctx)
	if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) || turn != nil && turn.Transfer == "incremental" {
		return true
	}
	previous := strings.TrimSpace(gjson.GetBytes(req.Payload, "previous_response_id").String())
	if previous == "" {
		return false
	}
	if turn != nil || gjson.GetBytes(req.Payload, "type").Exists() {
		return true
	}
	// Untyped legacy SDK requests also support externally mapped IDs (including
	// local compaction). Never treat an unknown ID as such a mapping.
	_, ids := e.sessionStores()
	ids.mu.Lock()
	state := ids.sessions[executionSessionIDFromOptions(opts)]
	ids.mu.Unlock()
	return state == nil || state.responseGeneration(previous) != 0 || state.upstreamIDForDownstream(previous) == previous
}

func (e *XAIWebsocketsExecutor) observeHTTP(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) error {
	if !cliproxyexecutor.DownstreamWebsocket(ctx) && !cliproxyexecutor.RequiredUpstreamWebsocket(ctx) && cliproxyexecutor.WebsocketTurnFromContext(ctx) == nil {
		return nil
	}
	if e.requiresConnection(ctx, req, opts) {
		return cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	if cliproxyexecutor.DownstreamWebsocket(ctx) {
		cliproxyexecutor.ObserveWSTransport(ctx, "websocket", "http", "", "", "")
	}
	return nil
}

// Lock the session before looking up its transcript. A queued turn may have
// lost its session to close or credential retirement while waiting for reqMu.
func (e *XAIWebsocketsExecutor) acquireWebsocketTurn(ctx context.Context, sessionID string, req cliproxyexecutor.Request, auth *cliproxyauth.Auth, wsURL string) (*codexWebsocketSession, *xaiWebsocketIDState, func(), error) {
	store, ids := e.sessionStores()
	var sess *codexWebsocketSession
	var state *xaiWebsocketIDState
	if sessionID != "" {
		required := cliproxyexecutor.RequiredUpstreamWebsocket(ctx)
		if required {
			store.mu.Lock()
			sess = store.sessions[sessionID]
			store.mu.Unlock()
			if sess == nil {
				return nil, nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
			}
		} else {
			sess = e.getOrCreateSession(sessionID)
		}
		sess.reqMu.Lock()
		if !xaiAuthExecutionCurrent(auth) {
			sess.reqMu.Unlock()
			return nil, nil, nil, errXAIWebsocketSessionTerminated
		}
		var authID string
		if auth != nil {
			authID = auth.ID
		}
		reset := xaiWebsocketConversationIdentityChanged(sess, authID, auth.RuntimeInstanceID(), wsURL)
		if required && reset {
			sess.reqMu.Unlock()
			return nil, nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
		}
		state = acquireXAIWebsocketIDStateForSession(store, ids, sess, reset)
		if state == nil {
			sess.reqMu.Unlock()
			return nil, nil, nil, errXAIWebsocketSessionTerminated
		}
	} else {
		// Request metadata can identify a reusable conversation even without
		// a reusable transport. A prompt cache key alone lasts only in flight.
		id := xaiMetadataString(req.Metadata, cliproxyexecutor.ExecutionSessionMetadataKey)
		if raw, ok := req.Metadata[cliproxyexecutor.ExecutionSessionMetadataKey].([]byte); ok {
			id = strings.TrimSpace(string(raw))
		}
		persistent := id != ""
		if !persistent {
			id = strings.TrimSpace(gjson.GetBytes(req.Payload, "prompt_cache_key").String())
		}
		state = ids.acquire(id, persistent)
	}
	release := func() {
		ids.release(state)
		if sess != nil {
			sess.reqMu.Unlock()
		}
	}
	if state == nil {
		return sess, nil, release, nil
	}
	select {
	case state.turn <- struct{}{}:
		// A metadata-only turn may have waited across an explicit close.
		ids.mu.Lock()
		current := ids.sessions[state.sessionID] == state
		ids.mu.Unlock()
		if !current {
			<-state.turn
			release()
			return nil, nil, nil, errXAIWebsocketSessionTerminated
		}
		return sess, state, func() {
			<-state.turn
			release()
		}, nil
	case <-ctx.Done():
		release()
		return nil, nil, nil, ctx.Err()
	}
}

func acquireXAIWebsocketIDStateForSession(store *codexWebsocketSessionStore, ids *xaiWebsocketIDStateStore, sess *codexWebsocketSession, reset bool) *xaiWebsocketIDState {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.sessions[sess.sessionID] != sess {
		return nil
	}
	ids.mu.Lock()
	defer ids.mu.Unlock()
	if reset {
		ids.removeLocked(sess.sessionID)
	}
	return ids.acquireLocked(sess.sessionID, true)
}

func newXAIWebsocketRequestIDMapperForState(state *xaiWebsocketIDState, downstreamRequest []byte) *xaiWebsocketRequestIDMapper {
	if state == nil {
		return nil
	}
	downstreamPreviousID := strings.TrimSpace(gjson.GetBytes(downstreamRequest, "previous_response_id").String())
	upstreamPreviousID := downstreamPreviousID
	if downstreamPreviousID != "" {
		upstreamPreviousID = state.upstreamIDForDownstream(downstreamPreviousID)
	}
	return &xaiWebsocketRequestIDMapper{
		state:                state,
		downstreamPreviousID: downstreamPreviousID,
		upstreamPreviousID:   upstreamPreviousID,
	}
}

func (s *xaiWebsocketIDState) upstreamIDForDownstream(downstreamID string) string {
	downstreamID = strings.TrimSpace(downstreamID)
	if s == nil || downstreamID == "" {
		return downstreamID
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if upstreamID, ok := s.downstreamToUpstream[downstreamID]; ok {
		return strings.TrimSpace(upstreamID)
	}
	return downstreamID
}

func (s *xaiWebsocketIDState) mapDownstreamToUpstream(downstreamID string, upstreamID string) {
	downstreamID = strings.TrimSpace(downstreamID)
	if s == nil || downstreamID == "" {
		return
	}
	s.mu.Lock()
	if s.downstreamToUpstream == nil {
		s.downstreamToUpstream = make(map[string]string)
	}
	s.downstreamToUpstream[downstreamID] = strings.TrimSpace(upstreamID)
	s.mu.Unlock()
}

func (s *xaiWebsocketIDState) snapshotTranscriptInput() []byte {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.transcriptInput) == 0 {
		return nil
	}
	return xaiMarshalRawMessages(s.transcriptInput)
}

func (s *xaiWebsocketIDState) prependTranscriptInput(payload []byte) []byte {
	if s == nil || len(payload) == 0 {
		return payload
	}
	s.mu.Lock()
	prefix := make([]json.RawMessage, 0, len(s.transcriptInput))
	for _, item := range s.transcriptInput {
		prefix = append(prefix, bytes.Clone(item))
	}
	s.mu.Unlock()
	if len(prefix) == 0 {
		return payload
	}
	current := xaiJSONRawMessages(gjson.GetBytes(payload, "input"))
	merged := append(prefix, current...)
	out, errSet := sjson.SetRawBytes(payload, "input", xaiMarshalRawMessages(merged))
	if errSet != nil {
		return payload
	}
	return out
}

func (s *xaiWebsocketIDState) recordTranscriptTurn(requestPayload []byte, completedPayload []byte) {
	if s == nil || len(requestPayload) == 0 || len(completedPayload) == 0 {
		return
	}
	inputItems := xaiJSONRawMessages(gjson.GetBytes(requestPayload, "input"))
	outputItems := xaiJSONRawMessages(gjson.GetBytes(completedPayload, "response.output"))
	if len(inputItems) == 0 && len(outputItems) == 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.TrimSpace(gjson.GetBytes(requestPayload, "previous_response_id").String()) == "" {
		s.transcriptInput = nil
	}
	s.transcriptInput = append(s.transcriptInput, inputItems...)
	s.transcriptInput = append(s.transcriptInput, outputItems...)
}

func (s *xaiWebsocketIDState) replaceTranscriptWithItems(items ...[]byte) {
	if s == nil {
		return
	}
	next := make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		item = bytes.TrimSpace(item)
		if len(item) == 0 || !json.Valid(item) {
			continue
		}
		next = append(next, bytes.Clone(item))
	}
	s.mu.Lock()
	s.transcriptInput = next
	s.mu.Unlock()
}

func xaiJSONRawMessages(result gjson.Result) []json.RawMessage {
	if !result.Exists() || !result.IsArray() {
		return nil
	}
	items := result.Array()
	out := make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		raw := bytes.TrimSpace([]byte(item.Raw))
		if len(raw) == 0 || !json.Valid(raw) {
			continue
		}
		out = append(out, bytes.Clone(raw))
	}
	return out
}

func xaiMarshalRawMessages(items []json.RawMessage) []byte {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(bytes.TrimSpace(item))
	}
	buf.WriteByte(']')
	return buf.Bytes()
}

func (m *xaiWebsocketRequestIDMapper) upstreamRequestPayload(payload []byte) []byte {
	if m == nil || len(payload) == 0 || m.downstreamPreviousID == m.upstreamPreviousID {
		return payload
	}
	if m.upstreamPreviousID == "" {
		out, errDelete := sjson.DeleteBytes(payload, "previous_response_id")
		if errDelete == nil {
			if m.downstreamPreviousID != "" && m.state != nil {
				out = m.state.prependTranscriptInput(out)
			}
			return out
		}
		return payload
	}
	out, errSet := sjson.SetBytes(payload, "previous_response_id", m.upstreamPreviousID)
	if errSet != nil {
		return payload
	}
	return out
}

func (m *xaiWebsocketRequestIDMapper) downstreamResponsePayload(payload []byte) []byte {
	if m == nil || len(payload) == 0 {
		return payload
	}
	upstreamResponseID := strings.TrimSpace(gjson.GetBytes(payload, "response.id").String())
	downstreamResponseID := m.downstreamIDForUpstreamResponse(upstreamResponseID)
	if downstreamResponseID == "" {
		return payload
	}
	return rewriteXAIWebsocketDownstreamIDs(payload, m.upstreamResponseID, downstreamResponseID, m.upstreamPreviousID, m.downstreamPreviousID)
}

func (m *xaiWebsocketRequestIDMapper) downstreamIDForUpstreamResponse(upstreamResponseID string) string {
	upstreamResponseID = strings.TrimSpace(upstreamResponseID)
	if m == nil || m.state == nil {
		return upstreamResponseID
	}
	if m.upstreamResponseID != "" {
		return m.downstreamResponseID
	}
	if upstreamResponseID == "" {
		return ""
	}

	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	m.upstreamResponseID = upstreamResponseID
	m.downstreamResponseID = upstreamResponseID
	if m.state.downstreamToUpstream == nil {
		m.state.downstreamToUpstream = make(map[string]string)
	}
	_, upstreamResponseIDSeen := m.state.downstreamToUpstream[upstreamResponseID]
	if (m.downstreamPreviousID != "" && m.upstreamPreviousID != "" && upstreamResponseID == m.upstreamPreviousID) || upstreamResponseIDSeen {
		m.state.sequence++
		m.downstreamResponseID = fmt.Sprintf("%s-xai-%d", upstreamResponseID, m.state.sequence)
	}
	m.state.downstreamToUpstream[upstreamResponseID] = upstreamResponseID
	m.state.downstreamToUpstream[m.downstreamResponseID] = upstreamResponseID
	return m.downstreamResponseID
}

func rewriteXAIWebsocketDownstreamIDs(payload []byte, upstreamResponseID string, downstreamResponseID string, upstreamPreviousID string, downstreamPreviousID string) []byte {
	upstreamResponseID = strings.TrimSpace(upstreamResponseID)
	downstreamResponseID = strings.TrimSpace(downstreamResponseID)
	upstreamPreviousID = strings.TrimSpace(upstreamPreviousID)
	downstreamPreviousID = strings.TrimSpace(downstreamPreviousID)
	if len(payload) == 0 || (upstreamResponseID == downstreamResponseID && upstreamPreviousID == downstreamPreviousID) {
		return payload
	}

	var value any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if errDecode := decoder.Decode(&value); errDecode != nil {
		return payload
	}
	if !rewriteXAIWebsocketDownstreamIDValue(value, upstreamResponseID, downstreamResponseID, upstreamPreviousID, downstreamPreviousID, "") {
		return payload
	}
	out, errMarshal := json.Marshal(value)
	if errMarshal != nil {
		return payload
	}
	return out
}

func rewriteXAIWebsocketDownstreamIDValue(value any, upstreamResponseID string, downstreamResponseID string, upstreamPreviousID string, downstreamPreviousID string, key string) bool {
	switch typed := value.(type) {
	case map[string]any:
		changed := false
		for childKey, childValue := range typed {
			if childString, ok := childValue.(string); ok {
				replaced := rewriteXAIWebsocketDownstreamIDString(childString, childKey, upstreamResponseID, downstreamResponseID, upstreamPreviousID, downstreamPreviousID)
				if replaced != childString {
					typed[childKey] = replaced
					changed = true
				}
				continue
			}
			if rewriteXAIWebsocketDownstreamIDValue(childValue, upstreamResponseID, downstreamResponseID, upstreamPreviousID, downstreamPreviousID, childKey) {
				changed = true
			}
		}
		return changed
	case []any:
		changed := false
		for i := range typed {
			if rewriteXAIWebsocketDownstreamIDValue(typed[i], upstreamResponseID, downstreamResponseID, upstreamPreviousID, downstreamPreviousID, key) {
				changed = true
			}
		}
		return changed
	default:
		return false
	}
}

func rewriteXAIWebsocketDownstreamIDString(value string, key string, upstreamResponseID string, downstreamResponseID string, upstreamPreviousID string, downstreamPreviousID string) string {
	switch key {
	case "id", "item_id":
		if upstreamResponseID != "" && downstreamResponseID != "" && downstreamResponseID != upstreamResponseID && strings.Contains(value, upstreamResponseID) {
			return strings.ReplaceAll(value, upstreamResponseID, downstreamResponseID)
		}
	case "previous_response_id":
		if upstreamPreviousID != "" && downstreamPreviousID != "" && value == upstreamPreviousID {
			return downstreamPreviousID
		}
	}
	return value
}

func (e *XAIWebsocketsExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if e == nil || e.XAIExecutor == nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("xai websockets executor: executor is nil")
	}
	if err := e.observeHTTP(ctx, req, opts); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return e.XAIExecutor.Execute(ctx, auth, req, opts)
}

func (e *XAIWebsocketsExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	runner, scoped, errPrepare := e.XAIExecutor.requestExecutor(ctx, req, opts)
	if errPrepare != nil {
		return nil, errPrepare
	}
	copyExecutor := *e
	copyExecutor.XAIExecutor = runner
	return copyExecutor.executeStreamWithPolicy(ctx, auth, req, scoped)
}
