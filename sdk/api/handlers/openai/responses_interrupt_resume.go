package openai

import (
	"errors"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// This single-use reference lives on the downstream socket. It carries no
// input, assistant output, tool state or authority to replay history locally.
type interruptedResponse struct {
	id, scope, model string
	binding          core.WebsocketBinding
	epoch            uint64
	routing          []byte
}

func (s *responsesWebsocketConnection) rememberInterruption(c *responsesWebsocketConversation, turn *core.WebsocketTurn, model string, input responsesWebsocketTurnInput) {
	id := s.socket.lastTerminalID
	local := turn.LocalInterrupt.Load()
	if !local && !turn.InterruptedParent(id) {
		return
	}
	// A full resend is self-contained even if the client interrupted an
	// HTTP stream or revoked the binding while the terminal was in flight.
	c.replayReason = core.WSRecoveryReasonInterrupted
	if id == "" {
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
	if local || turn.UsedHTTPFallback() || strings.TrimSpace(id) != id ||
		strings.HasPrefix(id, core.LocalCompactionResponsePrefix) || strings.HasPrefix(id, "resp_prewarm_") {
		return
	}
	binding, _ := turn.Binding()
	if binding.AuthID == "" || binding.AuthID != c.pinnedAuthID || binding.AuthID != c.lastAttemptedAuthID || c.affinity.Revoked() {
		return
	}
	s.conversations.upstreamScope = c.scope.Key()
	s.conversations.resume = &interruptedResponse{
		id: id, scope: s.conversations.upstreamScope, model: model, binding: binding, epoch: input.epoch,
		routing: interruptedRoutingSnapshot(input.history),
	}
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
func (r *interruptedResponse) normalize(payload []byte, allowed bool) ([]byte, []byte, *interfaces.ErrorMessage) {
	kind := gjson.GetBytes(payload, "type").Str
	if !allowed || (kind != wsRequestTypeCreate && kind != wsRequestTypeAppend) {
		return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: core.NewUpstreamWebsocketReplayRequiredError()}
	}
	if kind == wsRequestTypeAppend && !gjson.Get(websocketTranscriptView(payload), "input").IsArray() {
		return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: errors.New("websocket request requires array field: input")}
	}
	if len(r.routing) > 0 {
		payload = helps.InheritCodexWebsocketRouting(payload, r.routing)
	}
	return normalizeResponseCreateRequest(payload)
}

// Reuse the ordinary continuation allowlist without retaining a transcript,
// tool output, instructions or free-form metadata. The executor still checks
// the resolved route on the actual socket before sending the next frame.
func interruptedRoutingSnapshot(history []byte) []byte {
	if len(history) == 0 || !util.JSONMayContainAnyField(history, "prompt_cache_key", "client_metadata") {
		return nil
	}
	ids := helps.InheritCodexWebsocketRouting([]byte("{}"), history)
	if len(ids) <= 2 || len(ids) > 4<<10 {
		return nil
	}
	return ids
}
