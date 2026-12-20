package openai

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// One handler goroutine owns the queue, routing binding and downstream writes.
// Ordinary creates still use the full request dispatcher, one admission per turn.
type responsesSocket struct {
	input                           <-chan responsesWebsocketRequestMessage
	pending                         []responsesWebsocketRequestMessage
	pendingBytes                    int
	steering                        bool
	access                          *access.Manager
	live                            *handlers.BaseAPIHandler
	turn                            *core.WebsocketTurn
	resume                          *interruptedResponse
	bound                           core.WebsocketBinding
	scope, model, activeID, waiting string
	lastTerminalID                  string
	lastTerminalOK                  bool
	// Recent acknowledgements can only settle an interrupt. A steer may
	// continue only the latest successful, matching parent.
	recentTerminals [8]string
	recentNext      int
}

func (s *responsesSocket) next(ctx context.Context, writer *responsesWebsocketWriter, cancel context.CancelCauseFunc) (message responsesWebsocketRequestMessage) {
	if len(s.pending) > 0 {
		message = s.pending[0]
		s.pending[0] = responsesWebsocketRequestMessage{}
		s.pending = s.pending[1:]
		s.pendingBytes -= len(message.payload)
		return
	}
	// The handler owns Pings both here and during forwarding. The socket's
	// cancellation hook closes the connection to unblock a stalled write.
	interval := handlers.StreamingKeepAliveInterval(s.live.ConfigSnapshot())
	var timer *time.Timer
	var ping <-chan time.Time
	if interval > 0 {
		timer = time.NewTimer(interval)
		defer timer.Stop()
		ping = timer.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case message = <-s.input:
			return
		case <-ping:
			if ctx.Err() != nil {
				return
			}
			if errPing := writer.WriteControl(websocket.PingMessage, nil, time.Time{}); errPing != nil {
				cancel(errPing)
				return
			}
			timer.Reset(interval)
		}
	}
}

func (s *responsesSocket) authorize(c *gin.Context) error {
	if s.access == nil {
		return nil
	}
	request := c.Request.Clone(c.Request.Context())
	result, err := s.access.Authenticate(request.Context(), request)
	if err != nil {
		return errors.New("websocket authentication failed")
	}
	if result == nil && c.GetString("apiKey") == "" {
		return nil
	}
	metadata, _ := c.Get("accessMetadata")
	original, _ := metadata.(map[string]string)
	if result == nil || result.Principal != c.GetString("apiKey") || result.Provider != c.GetString("accessProvider") || !maps.Equal(original, result.Metadata) {
		return errors.New("websocket authentication changed; reconnect")
	}
	return nil
}

// A steered transcript may include input known only to the old upstream.
// After a manual release require a fresh create before accepting controls or
// continuations. Never interrupt an active response or forward its ID.
func (s *responsesSocket) releaseUnboundControl(states *responsesWebsocketConversations) {
	owner := states.states[s.scope]
	if !owner.releaseUnboundPin() {
		return
	}
	owner.lastRequest, owner.lastResponseOutput, owner.lastResponseID = nil, nil, ""
	owner.resetReferences()
	// Drop this reference only. Other authenticated connections may still
	// need the shared pairs to finish their own turns.
	releaseResponsesWebsocketToolPairState(owner.sharedKey)
	owner.sharedKey, owner.tools = "", newWebsocketToolPairState()
	s.bound = core.WebsocketBinding{}
	s.resume = nil
	s.scope, s.model, s.waiting, s.lastTerminalID = "", "", "", ""
	s.lastTerminalOK = false
	clear(s.recentTerminals[:])
	s.recentNext = 0
}

func (s *responsesSocket) validateBinding(c *gin.Context, h *OpenAIResponsesAPIHandler, model, scope string) error {
	if s.bound.AuthID == "" {
		return nil
	}
	if s.scope != scope || model != "" && thinking.ParseSuffix(model).ModelName != thinking.ParseSuffix(s.model).ModelName {
		return errors.New("a steering websocket cannot change model or conversation")
	}
	if cfg := h.ConfigSnapshot(); cfg == nil || !cfg.CodexResponseSteering {
		return errors.New("response steering is disabled; reconnect")
	}
	ctx := context.WithValue(c.Request.Context(), "gin", c)
	if err := h.AuthManager.AuthorizeWebsocketControl(ctx, s.bound, false); err != nil {
		return err
	}
	a, ok := h.AuthManager.GetByID(s.bound.AuthID)
	if !ok || !websocketUpstreamSupportsIncrementalInput(a.Attributes, a.Metadata) || !h.AuthManager.AuthSupportsRouteModel(a, s.model) {
		return core.NewUpstreamWebsocketReplayRequiredError()
	}
	return nil
}

func (s *responsesSocket) finish(scope, model string) {
	binding, waiting := s.turn.Binding()
	if s.turn.Steering && binding.AuthID != "" {
		s.bound, s.scope, s.model, s.waiting = binding, scope, model, waiting
	}
	s.activeID = ""
	s.turn = nil
}

func websocketControlError(writer *responsesWebsocketWriter, payload []byte, status int, err error) error {
	if coded, ok := err.(interface{ StatusCode() int }); ok && coded.StatusCode() >= 400 {
		status = coded.StatusCode()
	}
	raw, buildErr := buildResponsesWebsocketErrorPayload(&interfaces.ErrorMessage{StatusCode: status, Error: err})
	if buildErr != nil {
		return buildErr
	}
	if event := gjson.GetBytes(payload, "event_id"); event.Type == gjson.String && len(event.Str) <= 1024 {
		raw, _ = sjson.SetBytes(raw, "event_id", event.Str)
	}
	// A rejected control does not end the response currently being generated.
	return writeResponsesWebsocketPayload(writer, nil, raw, time.Now())
}

func (s *responsesSocket) enqueue(message responsesWebsocketRequestMessage) error {
	raw := message.payload
	if len(s.pending) >= 16 || len(raw) > responsesWebsocketHistoryBytesLimit-s.pendingBytes {
		return errors.New("too many queued websocket requests")
	}
	s.pending = append(s.pending, message)
	s.pendingBytes += len(raw)
	return nil
}

// The visible terminal was the acknowledgement. An extra top-level error here
// would be consumed by a different turn on clients that pipeline requests.
func (s *responsesSocket) completedInterrupt(raw []byte) bool {
	if gjson.GetBytes(raw, "type").Str != "response.interrupt" {
		return false
	}
	id := gjson.GetBytes(raw, "response_id")
	return id.Type == gjson.String && id.Str != "" && id.Str != s.activeID && slices.Contains(s.recentTerminals[:], id.Str)
}

// While the response is active, bounded pipelining leaves control frames
// reachable even if the peer has already queued the next explicit create.
func (s *responsesSocket) handle(c *gin.Context, h *OpenAIResponsesAPIHandler, writer *responsesWebsocketWriter, message responsesWebsocketRequestMessage, completed bool) (localInterrupt bool, err error) {
	raw := message.payload
	reject := func(status int, err error) (bool, error) {
		return false, websocketControlError(writer, raw, status, err)
	}
	if !gjson.ValidBytes(raw) {
		return reject(400, errors.New("invalid websocket request JSON"))
	}
	kind := gjson.GetBytes(raw, "type").Str
	switch {
	case kind == wsRequestTypeCreate || kind == wsRequestTypeAppend || completed && kind == "response.steer" && s.steering:
		if err := s.enqueue(message); err != nil {
			return reject(http.StatusTooManyRequests, err)
		}
		return false, nil
	case kind == "response.steer" || kind == "response.interrupt":
	default:
		return reject(400, errors.New("unsupported websocket control"))
	}
	if err = s.authorize(c); err != nil {
		return reject(401, err)
	}
	// A late interrupt may carry its original model while the client is
	// already using a different one. It cannot affect the new active turn.
	if kind == "response.interrupt" && s.completedInterrupt(raw) {
		return false, nil
	}
	if model := gjson.GetBytes(raw, "model").Str; model != "" && thinking.ParseSuffix(model).ModelName != thinking.ParseSuffix(s.model).ModelName {
		return reject(400, errors.New("control cannot change model"))
	}
	key := "response_id"
	if kind == "response.steer" {
		key = "previous_response_id"
	}
	id := gjson.GetBytes(raw, key)
	if id.Type != gjson.String || id.Str == "" || id.Str != s.activeID {
		return reject(400, core.ErrNoActiveResponse)
	}
	binding, _ := s.turn.Binding()
	if binding.AuthID == "" {
		if kind == "response.interrupt" {
			return true, nil
		}
		return reject(400, errors.New("steering requires an active Codex websocket"))
	}
	ctx := context.WithValue(c.Request.Context(), "gin", c)
	if denied := h.ValidateProviderAccess(ctx, "codex"); denied != nil {
		return reject(denied.StatusCode, denied.Error)
	}
	var ids core.CorrelationIDs
	if kind == "response.steer" {
		// The forwarding handler is frozen for the current response. A new
		// control must also be allowed by the current server configuration.
		if cfg := s.live.ConfigSnapshot(); cfg == nil || !cfg.CodexResponseSteering {
			return reject(http.StatusForbidden, errors.New("response steering is disabled; reconnect"))
		}
		ids = h.AuthManager.WebsocketSteerUsageIDs(ctx, raw)
	}
	action, err := s.turn.SubmitControl(raw, func(binding core.WebsocketBinding, steer bool) error {
		return h.AuthManager.AuthorizeWebsocketControl(ctx, binding, steer)
	}, ids)
	if err != nil {
		if errors.Is(err, core.ErrControlWrite) {
			return false, err
		}
		return reject(400, err)
	}
	if action == core.WebsocketSteerWhenIdle {
		if !s.steering || len(s.pending) != 0 {
			return reject(http.StatusBadRequest, core.ErrNoActiveResponse)
		}
		// Re-check the terminal ID and status after client delivery. The
		// original epoch and the normal per-turn admission both still apply.
		message.afterCompletion = true
		if errQueue := s.enqueue(message); errQueue != nil {
			return reject(http.StatusTooManyRequests, errQueue)
		}
	}
	return false, nil
}

func (s *responsesSocket) localInterrupt(writer *responsesWebsocketWriter, indexed map[int64][]byte, fallback [][]byte) error {
	raw := []byte(`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"interrupted"}}}`)
	raw, _ = sjson.SetBytes(raw, "response.id", s.activeID)
	raw, _ = sjson.SetRawBytes(raw, "response.output", responseCompletedOutputFromPayloadWithFallback(nil, indexed, fallback))
	if err := writeResponsesWebsocketTerminalPayload(writer, nil, raw, time.Now()); err != nil {
		return err
	}
	s.recordTerminal(s.activeID, false)
	return nil
}

func (s *responsesSocket) recordTerminal(id string, successful bool) {
	s.lastTerminalID, s.lastTerminalOK = "", false
	if id != "" && len(id) <= 1024 && (s.activeID == "" || s.activeID == id) {
		if s.activeID != "" {
			s.lastTerminalID, s.lastTerminalOK = s.activeID, successful
		} else {
			// A prewarm, or a terminal without a preceding response.created,
			// settles an interrupt but supplies no evidence for an idle steer.
			s.lastTerminalID = strings.Clone(id)
		}
		s.recentTerminals[s.recentNext] = s.lastTerminalID
		s.recentNext = (s.recentNext + 1) % len(s.recentTerminals)
	}
	s.activeID = ""
}

func (s *responsesSocket) deliveredParent(raw []byte) bool {
	return s.lastTerminalOK && s.lastTerminalID != "" &&
		gjson.GetBytes(raw, "previous_response_id").Str == s.lastTerminalID
}

// For an idle control the dispatcher must verify the original binding first.
// The executor applies credential tool policy to the control before sending it.
func (s *responsesSocket) idleRequest(raw []byte) ([]byte, error) {
	id := gjson.GetBytes(raw, "previous_response_id")
	if !s.steering || s.bound.AuthID == "" || id.Type != gjson.String || strings.TrimSpace(id.Str) == "" || s.waiting != "" {
		return nil, errors.New("response.steer requires an established Codex websocket and previous_response_id")
	}
	request := []byte(`{"type":"response.create","input":[]}`)
	request, _ = sjson.SetBytes(request, "model", s.model)
	request, _ = sjson.SetBytes(request, "previous_response_id", id.Str)
	return request, nil
}

// prepare validates connection ownership before selecting or mutating any
// conversation history. Idle controls only use a create envelope for routing.
func (s *responsesSocket) prepare(c *gin.Context, h *OpenAIResponsesAPIHandler, conversations *responsesWebsocketConversations, payload []byte) (request, initialSteer []byte, err error) {
	if !gjson.ValidBytes(payload) {
		return nil, nil, errors.New("invalid websocket request JSON")
	}
	kind := gjson.GetBytes(payload, "type").Str
	if kind == "response.interrupt" {
		return nil, nil, core.ErrNoActiveResponse
	}
	if s.bound.AuthID != "" {
		scope := conversations.requestScope(payload, c.Request.Header)
		if err = s.validateBinding(c, h, gjson.GetBytes(payload, "model").Str, scope.Key()); err != nil {
			return nil, nil, err
		}
		if s.waiting != "" && gjson.GetBytes(payload, "previous_response_id").Str != s.waiting {
			return nil, nil, errors.New("continue the response waiting for required input")
		}
	}
	if kind == "response.steer" {
		request, err = s.idleRequest(payload)
		return request, payload, err
	}
	if kind == wsRequestTypeCreate {
		if input := gjson.Get(websocketTranscriptView(payload), "input"); input.Type == gjson.String {
			// Support Responses text shorthand while keeping every retained
			// transcript in the array form required by append and replay.
			payload, err = sjson.SetBytes(payload, "input", []map[string]string{{"role": "user", "content": input.Str}})
			if err != nil {
				return nil, nil, err
			}
		}
	}
	return payload, nil, nil
}

func (s *responsesSocket) normalize(payload []byte, conversation *responsesWebsocketConversation, incremental bool) ([]byte, []byte, *interfaces.ErrorMessage) {
	if conversation.replayReason != 0 && gjson.GetBytes(payload, "previous_response_id").Str == "" {
		kind := gjson.GetBytes(payload, "type").Str
		if s.bound.AuthID != "" && !incremental || kind == wsRequestTypeAppend {
			return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: core.NewUpstreamWebsocketReplayRequiredError()}
		}
		if kind == wsRequestTypeCreate {
			// A standalone resend is authoritative, even with only user messages.
			// Never drop repeats based on text equality.
			if gjson.GetBytes(payload, "previous_response_id").Exists() {
				payload, _ = sjson.DeleteBytes(payload, "previous_response_id")
			}
			return normalizeResponseCreateRequest(payload)
		}
	}
	if s.bound.AuthID != "" {
		if !incremental {
			return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: core.NewUpstreamWebsocketReplayRequiredError()}
		}
		if gjson.GetBytes(payload, "previous_response_id").Str == "" {
			switch gjson.GetBytes(payload, "type").Str {
			case wsRequestTypeCreate:
				// A standalone create must never replay a steered transcript.
				return normalizeResponseCreateRequest(payload)
			case wsRequestTypeAppend:
				if conversation.lastResponseID == "" {
					return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: core.NewUpstreamWebsocketReplayRequiredError()}
				}
				payload, _ = sjson.SetBytes(payload, "previous_response_id", conversation.lastResponseID)
			}
		}
	}
	return normalizeResponsesWebsocketRequestWithContext(payload, conversation.lastRequest, conversation.lastResponseOutput, conversation.lastResponseID, incremental)
}
