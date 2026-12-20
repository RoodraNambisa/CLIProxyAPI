package openai

import (
	"errors"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// This single-use reference lives on the downstream socket. It carries no
// input, assistant output, tool state or authority to replay history locally.
type interruptedResponse struct {
	id, scope, model string
	binding          core.WebsocketBinding
	epoch            uint64
}

func (s *responsesWebsocketConnection) rememberInterruption(c *responsesWebsocketConversation, turn *core.WebsocketTurn, model string, epoch uint64) {
	id := s.socket.lastTerminalID
	if !turn.InterruptedParent(id) || turn.UsedHTTPFallback() || strings.TrimSpace(id) != id || strings.HasPrefix(id, core.LocalCompactionResponsePrefix) {
		return
	}
	binding, _ := turn.Binding()
	if binding.AuthID == "" || binding.AuthID != c.pinnedAuthID || binding.AuthID != c.lastAttemptedAuthID || c.affinity.Revoked() {
		return
	}
	// A peer may reuse an ID. Do not let an older success turn this reference
	// into a persistent fork point or authorize replay on a different route.
	if c.lastResponseID == id {
		c.lastResponseID, c.lastDelivered = "", false
	}
	for i, ref := range c.earlierResponses {
		if ref.id == id {
			c.earlierResponses[i] = responsesWebsocketReference{}
		}
	}
	s.conversations.upstreamScope = c.scope.Key()
	c.replayReason = core.WSRecoveryReasonInterrupted
	s.socket.resume = &interruptedResponse{id: id, scope: c.scope.Key(), model: model, binding: binding, epoch: epoch}
}

func (r *interruptedResponse) matches(c *responsesWebsocketConversation, payload []byte, pin, instanceID string, epoch *atomic.Uint64) bool {
	if pin == "" || pin != r.binding.AuthID || c.scope.Key() != r.scope || c.affinity.Revoked() || (epoch != nil && epoch.Load() != r.epoch) {
		return false
	}
	if model := gjson.GetBytes(payload, "model"); model.Exists() && model.Str != r.model {
		return false
	}
	return instanceID == r.binding.InstanceID
}

// Only an explicit reference can use this path, including on an interrupted
// first turn with no successful transcript. The executor enforces socket reuse.
func (r *interruptedResponse) withModel(payload []byte) []byte {
	if r != nil && !gjson.GetBytes(payload, "model").Exists() && gjson.GetBytes(payload, "previous_response_id").Str == r.id {
		payload, _ = sjson.SetBytes(payload, "model", r.model)
	}
	return payload
}

func normalizeInterruptedResponse(payload []byte, allowed bool) ([]byte, []byte, *interfaces.ErrorMessage) {
	kind := gjson.GetBytes(payload, "type").Str
	if !allowed || (kind != wsRequestTypeCreate && kind != wsRequestTypeAppend) {
		return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: core.NewUpstreamWebsocketReplayRequiredError()}
	}
	if kind == wsRequestTypeAppend && !gjson.Get(websocketTranscriptView(payload), "input").IsArray() {
		return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: errors.New("websocket request requires array field: input")}
	}
	return normalizeResponseCreateRequest(payload)
}
