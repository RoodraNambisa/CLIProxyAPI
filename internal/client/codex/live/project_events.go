package live

import (
	"bytes"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/sjson"
)

// Routing is decided by the first event, never by a URL parameter or by
// configuration changes later in a conversation.
type projectStart struct {
	body       []byte
	eventID    string
	model      string
	delegation string
}

func parseProjectStart(body []byte) (projectStart, error) {
	var start projectStart
	root := liveFields(body, "type", "event_id", "session")
	if liveString(root["type"]) != "session.start" {
		return start, errors.New("Send session.start as the first Live event")
	}
	start.eventID = liveString(root["event_id"])
	if len(start.eventID) > 512 {
		return projectStart{}, errors.New("Invalid Live event ID")
	}
	session := liveFields(root["session"], "model", "instructions", "input", "audio", "delegation", "triggers", "safety_identifier", "speech_eagerness", "store", "wake_policy")
	if !validLiveOptions(session) {
		return start, errLiveOptions
	}
	start.model = liveString(session["model"])
	if !auth.IsProjectLiveModel(start.model) {
		return start, errors.New("Expected a Live session with session.model gpt-live-1.1 or gpt-live-1.2")
	}
	if raw := session["audio"]; raw != nil {
		audio := liveFields(raw, "format", "output")
		if audio == nil || (audio["format"] != nil && liveFields(audio["format"], "type", "rate") == nil) ||
			(audio["output"] != nil && liveFields(audio["output"], "voice", "gain_db") == nil) {
			return start, errors.New("Invalid Live WebSocket audio configuration")
		}
	}
	if raw := session["delegation"]; raw != nil && !bytes.Equal(raw, []byte("null")) {
		model, ok := projectDelegation(raw, "", false)
		if !ok {
			return start, errors.New("Use client delegation or a configured Responses model with optional web_search")
		}
		start.delegation = model
	}
	start.body = body
	return start, nil
}

func (s projectStart) forModel(model string) ([]byte, error) {
	if model == s.model {
		return s.body, nil
	}
	// Only configured OpenAI-compatible aliases can change the wire model.
	body, err := sjson.SetBytes(s.body, "session.model", model)
	if len(body) > MaxLiveEnvelope {
		return nil, errLiveTooLarge
	}
	return body, err
}

func projectDelegation(raw json.RawMessage, bound string, update bool) (string, bool) {
	fields := liveFields(raw, "type", "responses", "acknowledgement_delay_ms")
	switch liveString(fields["type"]) {
	case "client":
		return "", bound == "" && fields["responses"] == nil
	case "responses":
		if update && bound == "" {
			return "", false
		}
		if update && fields["responses"] == nil {
			return bound, true
		}
		responses := liveFields(fields["responses"], "model", "instructions", "tools", "tool_choice", "max_output_tokens", "parallel_tool_calls", "include_input_audio")
		model := liveBackendModel(responses, bound)
		return model, model != ""
	}
	return "", false
}

// Inspect the entire JSON envelope before committing a frame. The frequent
// audio path avoids a map, base64 decoding and a second copy of the samples.
func validProjectCommand(body []byte, bound string) bool {
	if !utf8.Valid(body) || !json.Valid(body) {
		return false
	}
	if audio, ok := bytes.CutPrefix(body, []byte(`{"type":"session.input_audio.append","audio":"`)); ok {
		if value, ok := bytes.CutSuffix(audio, []byte(`"}`)); ok && !bytes.ContainsAny(value, `"\`) {
			return true
		}
	}
	root := liveFields(body)
	switch liveString(root["type"]) {
	case "", "session.start", "session.warm":
		return false
	case "response.create":
		// Live takes its model and tool policy from the session, never a
		// standalone Responses request.
		return bound != "" && liveFields(body, "type", "event_id") != nil
	case "session.update":
		if len(body) > MaxLiveEnvelope || liveFields(body, "type", "event_id", "session") == nil {
			return false
		}
		session := liveFields(root["session"], "delegation", "triggers")
		if session == nil {
			return false
		}
		if raw := session["delegation"]; raw != nil {
			_, ok := projectDelegation(raw, bound, true)
			return ok
		}
	default:
		// Application commands (including response.create) cannot supply
		// a new session, model or backend configuration on this connection.
		return root["session"] == nil && root["model"] == nil && root["delegation"] == nil
	}
	return true
}
