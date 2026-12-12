package session

import (
	"bytes"
	"net/http"

	"github.com/tidwall/gjson"
)

// ExtractUsageIdentity keeps explicit client identifiers separate from routing
// aliases, account names, inferred histories and synthetic prompt cache keys.
func ExtractUsageIdentity(headers http.Header, payload []byte) (Identity, string) {
	header := func(names ...string) string {
		for _, name := range names {
			if id := explicitID(headerValue(headers, name)); id != "" {
				return id
			}
		}
		return ""
	}
	// Avoid copying the entire input transcript or embedded image data.
	field := func(path string) gjson.Result {
		if !bytes.Contains(payload, []byte(`"`+path+`"`)) {
			return gjson.Result{}
		}
		return gjson.GetBytes(payload, path)
	}
	bodyID := func(paths ...string) string {
		for _, path := range paths {
			if id := stringID(field(path)); id != "" {
				return id
			}
		}
		return ""
	}
	frame := field("client_metadata")
	turn := frame.Get("x-codex-turn-metadata")
	if turn.Type == gjson.String && len(turn.Str) <= 64<<10 && gjson.Valid(turn.Str) {
		turn = gjson.Parse(turn.Str)
	}
	roots := []gjson.Result{frame, turn, field("metadata")}
	sid := rootID(roots, "session_id", "session-id", "sessionId", "conversation_id")
	tid := rootID(roots, "thread_id", "thread-id", "threadId")
	parent := rootID(roots, "x-codex-parent-thread-id", "parent_thread_id", "parent_session_id", "forked_from_thread_id")
	request := rootID(roots, "x-client-request-id", "client_request_id", "request_id")

	if bytes.Contains(payload, []byte(`_id"`)) || bytes.Contains(payload, []byte(`Id"`)) {
		if request == "" {
			request = bodyID("client_request_id", "request_id")
		}
		if sid == "" && tid == "" {
			sid = bodyID("session_id", "sessionId", "conversation_id", "conversationId")
			tid = bodyID("thread_id", "threadId")
		}
		if parent == "" {
			parent = bodyID("parent_thread_id", "parent_session_id", "parent_conversation_id", "parentThreadId", "parentSessionId", "forked_from_thread_id")
		}
	}
	if request == "" {
		request = header("X-Client-Request-Id", "X-Request-Id")
	}
	if sid == "" && tid == "" && bytes.Contains(payload, []byte(`"conversation"`)) {
		sid = stringID(gjson.GetBytes(payload, "conversation.id"))
	}

	// A frame's lineage supersedes the upgrade headers, including a missing parent.
	if sid == "" && tid == "" {
		sid = header("Session-Id", "Session_id", "X-Session-ID", "X-Claude-Code-Session-ID", "X-Http-Session-Id", "X-Conversation-Id", "X-Grok-Session-Id")
		tid = header("Thread-Id", "Thread_id", "X-Thread-Id")
		if parent == "" {
			parent = header("X-Codex-Parent-Thread-Id", "X-Parent-Thread-Id", "X-Parent-Session-Id", "X-Parent-Conversation-Id")
		}
		raw := headerValue(headers, "X-Codex-Turn-Metadata")
		if len(raw) <= 64<<10 && gjson.Valid(raw) {
			turn = gjson.Parse(raw)
			if sid == "" {
				sid = stringID(turn.Get("session_id"))
			}
			if tid == "" {
				tid = stringID(turn.Get("thread_id"))
			}
			if parent == "" {
				parent = rootID([]gjson.Result{turn}, "parent_thread_id", "parent_session_id", "forked_from_thread_id")
			}
			if request == "" {
				request = stringID(turn.Get("request_id"))
			}
		}
	}
	if tid != "" {
		if parent == "" && tid != sid {
			parent = sid
		}
		sid = tid
	}
	if sid == "" || parent == sid {
		parent = ""
	}
	return Identity{SessionID: sid, ParentSessionID: parent}, request
}
