package helps

import (
	"net/http"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
	"golang.org/x/net/http/httpguts"
)

// InheritCodexWebsocketRouting carries only connection-scoped declarations
// from a successful turn in this conversation. A new create starts fresh.
func InheritCodexWebsocketRouting(payload, previous []byte) []byte {
	if len(previous) >= 16<<10 && !util.JSONMayContainAnyField(previous, "prompt_cache_key", "client_metadata") {
		return payload
	}
	if !gjson.GetBytes(payload, "prompt_cache_key").Exists() {
		if key := gjson.GetBytes(previous, "prompt_cache_key"); key.Type == gjson.String && uuid.Validate(key.Str) == nil {
			if next, err := sjson.SetBytes(payload, "prompt_cache_key", key.Str); err == nil {
				payload = next
			}
		}
	}
	current := gjson.GetBytes(payload, "client_metadata")
	if current.Exists() && !current.IsObject() {
		return payload
	}
	prior := gjson.GetBytes(previous, "client_metadata")
	if !prior.IsObject() {
		return payload
	}
	currentTurn := codexRoutingTurnObject(current.Get("x-codex-turn-metadata"))
	priorTurn := codexRoutingTurnObject(prior.Get("x-codex-turn-metadata"))
	for _, field := range []struct{ flat, nested string }{
		{"x-codex-window-id", "window_id"},
		{"x-codex-parent-thread-id", "parent_thread_id"},
		{"x-codex-installation-id", "installation_id"},
	} {
		if current.Get(field.flat).Exists() || current.Get(field.nested).Exists() || currentTurn.Get(field.nested).Exists() {
			continue
		}
		value := firstExplicitCodexRoutingString(priorTurn.Get(field.nested), prior.Get(field.flat), prior.Get(field.nested))
		if value != "" {
			if next, err := sjson.SetBytes(payload, "client_metadata."+field.flat, value); err == nil {
				payload = next
			}
		}
	}
	return payload
}

// SyncCodexWebsocketRoutingHeaders updates the compatibility aliases after
// convergence and explicit routing protection have produced the final body.
func SyncCodexWebsocketRoutingHeaders(headers http.Header, payload []byte) {
	SyncCodexFrameHeaders(headers, payload, true, nil)
}

// SyncCodexFrameHeaders reconciles handshake defaults with the projected frame.
// Credential headers and explicitly protected routing fields have already won.
func SyncCodexFrameHeaders(headers http.Header, payload []byte, websocket bool, reserved func(string) bool) {
	if headers == nil {
		return
	}
	syncHeader := func(name, value string, clearStale bool) {
		if value == "" && !clearStale {
			return
		}
		if value == codexRoutingHeader(headers, name) || (reserved != nil && reserved(name)) {
			return
		}
		if value != "" && httpguts.ValidHeaderFieldValue(value) {
			setCodexRoutingHeader(headers, name, value)
		} else if clearStale {
			setCodexRoutingHeader(headers, name, "")
			headers.Del(name)
		}
	}
	if websocket && codexRoutingHeader(headers, "Conversation_id") != "" {
		syncHeader("Conversation_id", gjson.GetBytes(payload, "prompt_cache_key").Str, true)
	}
	var metadata gjson.Result
	if len(payload) < 16<<10 || util.JSONMayContainAnyField(payload, "client_metadata") {
		metadata = gjson.GetBytes(payload, "client_metadata")
	}
	raw := metadata.Get("x-codex-turn-metadata")
	turn := codexRoutingTurnObject(raw)
	thread := firstExplicitCodexRoutingString(turn.Get("thread_id"), metadata.Get("thread_id"))
	previous := codexRoutingHeader(headers, "Thread-Id")
	if previous == "" {
		previous = gjson.Get(codexRoutingHeader(headers, "X-Codex-Turn-Metadata"), "thread_id").Str
	}
	foreign := thread != "" && previous != "" && thread != previous && (reserved == nil || !reserved("Thread-Id"))
	if websocket || previous != "" {
		syncHeader("Thread-Id", thread, false)
	}
	if websocket || codexRoutingHeader(headers, "X-Codex-Window-Id") != "" {
		syncHeader("X-Codex-Window-Id", firstExplicitCodexRoutingString(turn.Get("window_id"), metadata.Get("x-codex-window-id"), metadata.Get("window_id")), foreign)
	}
	syncHeader("X-Codex-Parent-Thread-Id", firstExplicitCodexRoutingString(turn.Get("parent_thread_id"), metadata.Get("x-codex-parent-thread-id"), metadata.Get("parent_thread_id")), foreign)
	if websocket || codexRoutingHeader(headers, "X-Codex-Installation-Id") != "" {
		syncHeader("X-Codex-Installation-Id", firstExplicitCodexRoutingString(turn.Get("installation_id"), metadata.Get("x-codex-installation-id"), metadata.Get("installation_id")), false)
	}
	if codexRoutingHeader(headers, "X-Codex-Turn-Metadata") != "" {
		value := ""
		if turn.IsObject() {
			value = turn.Raw
		}
		syncHeader("X-Codex-Turn-Metadata", value, foreign)
	}
	if request := codexRoutingHeader(headers, "X-Client-Request-Id"); request != "" {
		syncHeader("X-Client-Request-Id", firstExplicitCodexRoutingString(turn.Get("x-client-request-id"), metadata.Get("x-client-request-id")), foreign && request == previous)
	}
	session := firstExplicitCodexRoutingString(turn.Get("session_id"), metadata.Get("session_id"))
	if codexRoutingHeader(headers, "Session-Id") != "" {
		syncHeader("Session-Id", session, false)
		session = codexRoutingHeader(headers, "Session-Id")
	}
	if websocket {
		syncHeader("session_id", session, false)
	}
}

// RestoreCodexParentThreadHeader recovers an explicitly supplied reference when
// an intermediate client has omitted its compatibility header.
func RestoreCodexParentThreadHeader(headers http.Header, payload []byte) {
	if headers == nil || codexRoutingHeader(headers, "X-Codex-Parent-Thread-Id") != "" {
		return
	}
	metadata := gjson.GetBytes(payload, "client_metadata")
	parent := firstExplicitCodexRoutingString(codexRoutingTurnObject(metadata.Get("x-codex-turn-metadata")).Get("parent_thread_id"), metadata.Get("x-codex-parent-thread-id"), metadata.Get("parent_thread_id"))
	if parent != "" && httpguts.ValidHeaderFieldValue(parent) {
		setCodexRoutingHeader(headers, "X-Codex-Parent-Thread-Id", parent)
	}
}
