package openai

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Only a rejected continuation with another eligible route can request a
// client replay. In particular a tool call, delta, or partial result cannot
// be submitted a second time just because the transport failed.
func websocketRecoveryDecision(socket *responsesSocket, failure *interfaces.ErrorMessage, outputStarted bool) (replay, overloaded bool, pool *core.WebsocketRecovery) {
	if failure == nil || failure.Error == nil || handlers.IsErrorResponseRewritten(failure) {
		return
	}
	status := handlers.OriginalErrorStatusCode(failure)
	if status != http.StatusTooManyRequests && status != http.StatusServiceUnavailable && status != http.StatusBadGateway {
		return
	}
	if status != http.StatusTooManyRequests {
		body := failure.Error.Error()
		if source, ok := errors.AsType[interface {
			error
			ResponseBody() []byte
		}](failure.Error); ok {
			if raw := source.ResponseBody(); len(raw) > 0 {
				body = string(raw)
			}
		}
		for _, path := range []string{"error", "response.error", "body.error", "@this"} {
			node := gjson.Get(body, path)
			if node.Get("code").Str == "server_is_overloaded" || node.Get("type").Str == "service_unavailable_error" {
				overloaded = true
				break
			}
		}
		if !overloaded && !handlers.IsCooldownError(failure.Error) {
			return
		}
	}
	if socket != nil && socket.turn != nil {
		pool = socket.turn.Recovery.Load()
		replay = !outputStarted && socket.turn.Transfer == "incremental" && socket.turn.AllowRecovery && pool != nil && pool.Alternative
	}
	return
}

func (w *responsesWebsocketWriter) closeForRecovery(code int, reason string) error {
	if !w.closing.CompareAndSwap(false, true) {
		return websocket.ErrCloseSent
	}
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	err := w.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason), time.Time{})
	_ = w.conn.Close()
	if err != nil {
		return err
	}
	return websocket.ErrCloseSent
}

// A ready sibling invalidates an overload wait. Otherwise use the earliest
// observed pool deadline, with a single rounding policy for both header paths.
func websocketPoolHeaders(failure *interfaces.ErrorMessage, pool *core.WebsocketRecovery) *interfaces.ErrorMessage {
	if pool == nil || (!pool.Alternative && pool.RetryAt.IsZero()) {
		return failure
	}
	msg := *failure
	msg.Addon = failure.Addon.Clone()
	if msg.Addon == nil {
		msg.Addon = make(http.Header)
	}
	for name := range msg.Addon {
		if isWebsocketRetryHeader(name) {
			delete(msg.Addon, name)
		}
	}
	if !pool.Alternative {
		seconds := max(1, (time.Until(pool.RetryAt)+time.Second-1)/time.Second)
		msg.Addon.Set("Retry-After", strconv.FormatInt(int64(seconds), 10))
	}
	return &msg
}

func isWebsocketRetryHeader(name string) bool {
	return strings.EqualFold(name, "Retry-After") || strings.EqualFold(name, "Retry-After-Ms")
}

// Only a machine-readable replay request changes the meaning of the next
// standalone create. A normal application error must not discard history.
func (c *responsesWebsocketConversation) observeReplayRequest(failure *interfaces.ErrorMessage) {
	if failure == nil || failure.Error == nil {
		return
	}
	if _, ok := errors.AsType[*core.UpstreamWebsocketReplayRequiredError](failure.Error); ok {
		c.replayReason = core.WSRecoveryReasonParentMissing
		return
	}
	text := handlers.OriginalErrorText(failure)
	if gjson.Valid(text) && websocketErrorNode(gjson.Parse(text)).Get("code").Str == "previous_response_not_found" {
		c.replayReason = core.WSRecoveryReasonParentMissing
	}
}

// Normalize the error object used by strict Responses clients. Never copy
// arbitrary upstream response fields (which may include input or output).
func websocketErrorObject(raw []byte) []byte {
	node := websocketErrorNode(gjson.ParseBytes(raw))
	if !node.Exists() {
		return nil
	}
	return []byte(node.Raw)
}

// Match the same envelope and precedence as the error forwarded to the client.
func websocketErrorNode(node gjson.Result) gjson.Result {
	if node.IsArray() {
		if node.Get("#").Int() != 1 {
			return gjson.Result{}
		}
		node = node.Get("0")
	}
	for _, path := range []string{"error", "response.error", "body.error"} {
		if inner := node.Get(path); inner.IsObject() {
			return inner
		}
	}
	if node.IsObject() && !node.Get("response").Exists() && !node.Get("body").Exists() {
		return node
	}
	return gjson.Result{}
}

func normalizeWebsocketErrorFields(payload []byte, reconcile bool) []byte {
	for _, path := range []string{"error", "response.error"} {
		node := gjson.GetBytes(payload, path)
		if !node.IsObject() {
			continue
		}
		code := node.Get("code")
		if code.Type != gjson.String && code.Type != gjson.Null {
			value := strings.TrimSpace(node.Get("status").Str)
			if value == "" && !code.IsObject() && !code.IsArray() {
				value = code.String()
			}
			if value != "" {
				payload, _ = sjson.SetBytes(payload, path+".code", value)
			} else {
				payload, _ = sjson.DeleteBytes(payload, path+".code")
			}
		}
		nested := node.Get("headers")
		if !reconcile || !nested.IsObject() {
			continue
		}
		headers := nested.Map()
		for key := range headers {
			if isWebsocketRetryHeader(key) {
				delete(headers, key)
			}
		}
		gjson.GetBytes(payload, "headers").ForEach(func(k, v gjson.Result) bool {
			if isWebsocketRetryHeader(k.Str) {
				headers[strings.ToLower(k.Str)] = v
			}
			return true
		})
		if len(headers) == 0 {
			payload, _ = sjson.DeleteBytes(payload, path+".headers")
		} else {
			merged := make(map[string]any, len(headers))
			for key, v := range headers {
				merged[key] = v.Value()
			}
			payload, _ = sjson.SetBytes(payload, path+".headers", merged)
		}
	}
	return payload
}

// A credential can recover much later than the next eligible member of the
// same pool. Keep the wire header and existing numeric reset fields in sync.
// Never create reset fields or reinterpret provider-specific string values.
func reconcileWebsocketPoolPayload(payload []byte, pool *core.WebsocketRecovery, now time.Time) []byte {
	if pool == nil || pool.Alternative || pool.RetryAt.IsZero() {
		return payload
	}
	deadline := pool.RetryAt.Unix()
	if pool.RetryAt.Nanosecond() != 0 {
		deadline++
	}
	seconds := max(1, (pool.RetryAt.Sub(now)+time.Second-1)/time.Second)
	headers := gjson.GetBytes(payload, "headers")
	headers.ForEach(func(k, v gjson.Result) bool {
		if isWebsocketRetryHeader(k.Str) {
			payload, _ = sjson.DeleteBytes(payload, "headers."+k.Str)
		}
		return true
	})
	payload, _ = sjson.SetBytes(payload, "headers.Retry-After", strconv.FormatInt(int64(seconds), 10))
	for _, prefix := range []string{"", "error.", "response.error.", "body.error."} {
		if gjson.GetBytes(payload, prefix+"resets_at").Type == gjson.Number {
			payload, _ = sjson.SetBytes(payload, prefix+"resets_at", deadline)
		}
		if gjson.GetBytes(payload, prefix+"resets_in_seconds").Type == gjson.Number {
			payload, _ = sjson.SetBytes(payload, prefix+"resets_in_seconds", int64(seconds))
		}
	}
	return normalizeWebsocketErrorFields(payload, true)
}
