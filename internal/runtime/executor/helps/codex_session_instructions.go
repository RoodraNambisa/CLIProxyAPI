package helps

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"strings"
	"time"
	"unsafe"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	sessionInstructionMarker = "cpa_session_instructions"
	sessionInstructionPath   = "client_metadata." + sessionInstructionMarker
	instructionLifetime      = 24 * time.Hour
	instructionMaxBytes      = 32 << 10
	instructionSessions      = 512
)

type instructionError struct {
	status  int
	message string
}

func (e instructionError) Error() string      { return e.message }
func (e instructionError) StatusCode() int    { return e.status }
func (instructionError) SkipAuthResult() bool { return true }
func (instructionError) RetryOtherAuth() bool { return false }
func (instructionError) IsRequestStop() bool  { return true }

func instructionKey(ctx context.Context, credential *auth.Auth, req core.Request, opts core.Options) [32]byte {
	caller := explicitCaller(ctx, req, opts)
	if caller == "" || credential == nil || credential.ID == "" {
		return [32]byte{}
	}
	var session string
	incoming := originalHeaders(ctx)
	for _, headers := range []http.Header{opts.Headers, incoming} {
		for k, values := range headers {
			switch strings.ToLower(k) {
			case "session-id", "session_id", "x-session-id":
				for _, raw := range values {
					id := strings.TrimSpace(raw)
					if id == "" || len(id) > 256 || strings.ContainsAny(id, ",\r\n\x00") || session != "" && session != id {
						return [32]byte{}
					}
					session = id
				}
			}
		}
	}
	if session == "" {
		return [32]byte{}
	}
	// One handshake can carry several independent sessions and threads.
	raw := opts.OriginalRequest
	if len(raw) == 0 {
		raw = req.Payload
	}
	scope := snapshotCodexRequestScope(raw, false, opts.Headers, incoming)
	key, _ := json.Marshal([]string{caller, session, scope.SessionID, scope.ThreadID, scope.Kind, credential.ID, credential.RuntimeInstanceID(), req.Model})
	return sha256.Sum256(key)
}

func sessionInstructionFields(root gjson.Result) (gjson.Result, bool) {
	var marker gjson.Result
	seen := map[string]bool{}
	unique := true
	root.ForEach(func(key, value gjson.Result) bool {
		switch key.Str {
		case "type", "instructions", "input", "previous_response_id", "client_metadata":
			if seen[key.Str] {
				unique = false
			}
			seen[key.Str] = true
		}
		if key.Str == "client_metadata" && value.IsObject() {
			value.ForEach(func(k, v gjson.Result) bool {
				if k.Str == sessionInstructionMarker {
					if marker.Exists() {
						unique = false
					}
					marker = v
				}
				return true
			})
		}
		return true
	})
	return marker, unique
}

func instructionPrefix(item gjson.Result, digest [32]byte) bool {
	if typ := item.Get("type").Str; typ != "" && typ != "message" {
		return false
	}
	if item.Get("role").Str != "developer" {
		return false
	}
	text := item.Get("content")
	if text.IsArray() {
		if text.Get("#").Int() != 1 || text.Get("0.type").Str != "input_text" {
			return false
		}
		text = text.Get("0.text")
	}
	return text.Type == gjson.String && sha256.Sum256([]byte(text.Str)) == digest
}

// A turn keeps only request-local proof. No cached prompt is retained by a
// socket, copied into a log, or used to fill another credential's requests.
type CodexInstructionTurn struct {
	window           *sessionValueCache
	key, digest      [32]byte
	parent, created  string
	managed, invalid bool
}

func (t CodexInstructionTurn) LogBody(body []byte) []byte {
	if t.managed {
		return nil
	}
	return body
}

func mayHaveInstructions(body []byte) bool {
	return util.ContainsRequestToken(body, `"`+sessionInstructionMarker+`"`) || util.ContainsRequestToken(body, `\u`)
}

func (s *ClientSessions) PrepareCodexSessionInstructions(ctx context.Context, cfg *config.Config, credential *auth.Auth, req core.Request, opts core.Options, body []byte, ws bool) ([]byte, CodexInstructionTurn, error) {
	var turn CodexInstructionTurn
	if opts.SourceFormat != translator.FormatOpenAIResponse && opts.SourceFormat != translator.FormatCodex {
		return body, turn, nil
	}
	raw := req.Payload
	hasMarker := mayHaveInstructions(raw)
	if !hasMarker && (!ws || !util.ContainsRequestToken(raw, "previous_response_id")) {
		return body, turn, nil
	}
	root := gjson.Parse(unsafe.String(unsafe.SliceData(raw), len(raw)))
	var marker gjson.Result
	unique := true
	if hasMarker {
		marker, unique = sessionInstructionFields(root)
	}
	parent := strings.TrimSpace(root.Get("previous_response_id").Str)
	if !marker.Exists() && parent == "" {
		return body, turn, nil
	}
	invalid := instructionError{400, "Invalid session instructions payload."}
	if !unique || len(parent) > 256 {
		return body, turn, invalid
	}
	turn.parent = strings.Clone(parent)
	turn.window = &s.owner().instructions
	turn.key = instructionKey(ctx, credential, req, opts)
	if !marker.Exists() {
		return body, turn, nil
	}
	body, _ = sjson.DeleteBytes(body, sessionInstructionPath)
	if opts.Alt == "responses/compact" || root.Get("generate").Type == gjson.False || core.IsResponsesCompaction(raw, opts.Alt) {
		return body, turn, nil
	}
	if cfg != nil && cfg.Client.Codex.DisableSessionInstructions {
		return body, turn, instructionError{400, "Session instructions are disabled."}
	}
	if marker.Str != "start" && marker.Str != "reuse" {
		return body, turn, instructionError{400, "cpa_session_instructions must be start or reuse."}
	}
	if turn.key == [32]byte{} {
		return body, turn, instructionError{400, "Session instructions require an authenticated caller and an explicit session ID header."}
	}
	if kind := root.Get("type").Str; kind != "" && kind != "response.create" && kind != "response.append" {
		return body, turn, invalid
	}
	if parent != "" && !ws || root.Get("type").Str == "response.append" && parent == "" {
		return body, turn, core.NewUpstreamWebsocketReplayRequiredError()
	}
	value := root.Get("instructions")
	if value.Type != gjson.Null && value.Type != gjson.String || len(value.Str) > instructionMaxBytes {
		return body, turn, instructionError{400, "Session instructions must be a string of at most 32 KiB or null."}
	}
	input := gjson.GetBytes(body, "input")
	if input.Exists() && !input.IsArray() && input.Type != gjson.String {
		return body, turn, invalid
	}
	if err := ctx.Err(); err != nil {
		return body, turn, err
	}
	candidate := ""
	if marker.Str == "start" && parent == "" {
		candidate = value.Str
	}
	baseline := turn.window.load(turn.key, candidate, false, time.Now(), instructionLifetime, instructionSessions, instructionSessions*instructionMaxBytes)
	if baseline == "" {
		if marker.Str == "start" {
			return body, turn, instructionError{400, "Start requires non-empty session instructions."}
		}
		return body, turn, instructionError{http.StatusConflict, "Session instructions are missing or expired. Send start with full input."}
	}
	turn.managed = true
	turn.digest = sha256.Sum256([]byte(baseline))
	current := value.Str
	if current == baseline {
		current = ""
	}
	body, _ = sjson.SetBytes(body, "instructions", current)
	if parent == "" && !instructionPrefix(input.Get("0"), turn.digest) {
		prefix, _ := sjson.Set(`{"type":"message","role":"developer","content":[{"type":"input_text"}]}`, "content.0.text", baseline)
		content := ""
		if input.Type == gjson.String {
			user, _ := sjson.Set(`{"type":"message","role":"user","content":[{"type":"input_text"}]}`, "content.0.text", input.Str)
			content = "," + user
		} else if input.IsArray() && input.Get("0").Exists() {
			content = "," + input.Raw[1:len(input.Raw)-1]
		}
		body, _ = sjson.SetRawBytes(body, "input", []byte("["+prefix+content+"]"))
	}
	return body, turn, nil
}

func (t *CodexInstructionTurn) CheckFinal(body []byte) error {
	if mayHaveInstructions(body) && gjson.GetBytes(body, sessionInstructionPath).Exists() {
		return instructionError{400, "Reserved session instructions marker in outbound payload."}
	}
	if !t.managed {
		return nil
	}
	if gjson.GetBytes(body, "previous_response_id").Str != t.parent {
		return core.NewUpstreamWebsocketReplayRequiredError()
	}
	if t.parent == "" && !instructionPrefix(gjson.GetBytes(body, "input.0"), t.digest) {
		t.digest = [32]byte{}
	}
	return nil
}

// CodexInstructionChain is serialized by the WebSocket session's request
// lock. Only a created/completed pair on the same connection proves a parent.
type CodexInstructionChain struct {
	armed bool
	conn  *websocket.Conn
	last  CodexInstructionTurn
}

func (t *CodexInstructionTurn) Bind(chain *CodexInstructionChain, conn *websocket.Conn) error {
	if t.parent != "" && (t.managed || chain != nil && chain.armed) {
		if chain == nil || chain.conn != conn || chain.last.created != t.parent || chain.last.key != t.key || t.managed && !chain.last.managed {
			return core.NewUpstreamWebsocketReplayRequiredError()
		}
		if chain.last.managed {
			if t.window == nil {
				return core.NewUpstreamWebsocketReplayRequiredError()
			}
			value := t.window.load(t.key, "", false, time.Now(), instructionLifetime, instructionSessions, instructionSessions*instructionMaxBytes)
			if value == "" || sha256.Sum256([]byte(value)) != chain.last.digest {
				return core.NewUpstreamWebsocketReplayRequiredError()
			}
			t.managed, t.digest = true, chain.last.digest
		}
	}
	if chain != nil && (chain.armed || t.managed) {
		chain.armed = true
		chain.last = CodexInstructionTurn{}
		chain.conn = nil
	}
	return nil
}

func (t *CodexInstructionTurn) Observe(chain *CodexInstructionChain, conn *websocket.Conn, event []byte) {
	if chain == nil || !chain.armed || t.invalid {
		return
	}
	kind := gjson.GetBytes(event, "type").Str
	if kind != "response.created" && kind != "response.completed" && kind != "response.done" {
		return
	}
	id := gjson.GetBytes(event, "response.id").Str
	parent := gjson.GetBytes(event, "response.previous_response_id")
	if id == "" || len(id) > 256 || parent.Exists() && parent.Str != t.parent {
		t.invalid = true
		return
	}
	if kind == "response.created" {
		if t.created != "" {
			t.invalid = true
			return
		}
		t.created = strings.Clone(id)
		return
	}
	if status := gjson.GetBytes(event, "response.status").Str; id == t.created && (status == "" || status == "completed") && gjson.GetBytes(event, "response.error").Type == gjson.Null {
		chain.last = *t
		chain.last.window = nil
		chain.conn = conn
	}
}
