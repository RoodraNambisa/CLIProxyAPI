package live

import (
	"bytes"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/sjson"
)

// Routing is decided by the first event, never by a URL parameter or by
// configuration changes later in a conversation.
type projectStart struct {
	policy     livePolicy
	fork       bool
	body       []byte
	eventID    string
	model      string
	delegation string
}

func parseProjectStart(body []byte) (projectStart, error) {
	return projectSource{}.parseStart(body, config.MultimediaConfig{})
}
func (src projectSource) parseStart(body []byte, features config.MultimediaConfig) (projectStart, error) {
	var start projectStart
	start.fork = src.ref != nil
	root := liveFields(body, "type", "event_id", "session")
	if liveString(root["type"]) != "session.start" {
		return start, errors.New("Send session.start as the first Live event")
	}
	start.eventID = liveString(root["event_id"])
	if len(start.eventID) > 512 {
		return projectStart{}, errors.New("Invalid Live event ID")
	}
	session := liveFields(root["session"], "model", "instructions", "input", "audio", "delegation", "triggers", "safety_identifier", "speech_eagerness", "store", "wake_policy")
	if start.fork {
		session = liveFields(root["session"], "audio", "delegation", "store")
	}
	if !validLiveOptions(session) {
		return start, errLiveOptions
	}
	var err error
	start.policy, start.model, start.delegation, err = src.settings(session, features)
	if err != nil {
		return start, err
	}
	if raw := session["audio"]; raw != nil {
		audio := liveFields(raw, "format", "output")
		if audio == nil || (audio["format"] != nil && liveFields(audio["format"], "type", "rate") == nil) ||
			(audio["output"] != nil && liveFields(audio["output"], "voice", "gain_db") == nil) {
			return start, errors.New("Invalid Live WebSocket audio configuration")
		}
	}
	if start.fork && session["audio"] != nil && liveFields(session["audio"], "format") == nil {
		return start, errLiveOptions
	}
	start.body = body
	return start, nil
}

func (s projectStart) forModel(model string) ([]byte, error) {
	if s.fork || model == s.model {
		return s.body, nil
	}
	// Only configured OpenAI-compatible aliases can change the wire model.
	body, err := sjson.SetBytes(s.body, "session.model", model)
	if len(body) > MaxLiveEnvelope {
		return nil, errLiveTooLarge
	}
	return body, err
}

// Inspect the entire JSON envelope before committing a frame. The frequent
// audio path avoids a map, base64 decoding and a second copy of the samples.
func validProjectCommand(body []byte, bound string) bool {
	kind := "client"
	if bound != "" {
		kind = "responses"
	}
	return (livePolicy{kind: kind}).allowsCommand(body, bound, nil)
}
func (p livePolicy) allowsCommand(body []byte, bound string, allowed func(string) bool) bool {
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
	case "decision.create", "decision.item.create", "decision.item.delete":
		return p.tools && root["model"] == nil && root["session"] == nil && root["delegation"] == nil
	case "response.item.create":
		if p.kind != "responses" || liveFields(body, "type", "event_id", "item") == nil {
			return false
		}
		item := liveFields(root["item"])
		switch liveString(item["type"]) {
		case "function_call_output", "custom_tool_call_output":
			return p.tools && liveString(item["call_id"]) != "" && item["output"] != nil
		case "mcp_approval_response":
			return p.tools && liveString(item["approval_request_id"]) != "" && (string(item["approve"]) == "true" || string(item["approve"]) == "false")
		case "tool_search_output":
			var tools []json.RawMessage
			if !p.tools || json.Unmarshal(item["tools"], &tools) != nil || len(tools) > 128 {
				return false
			}
			for _, tool := range tools {
				if !allowedLiveTool(tool, true, false) {
					return false
				}
			}
			return true
		}
		return item != nil && item["model"] == nil && item["tools"] == nil
	case "response.create":
		// Live takes its model and tool policy from the session, never a
		// standalone Responses request.
		return p.kind == "responses" && bound != "" && liveFields(body, "type", "event_id") != nil
	case "session.update":
		if len(body) > MaxLiveEnvelope || liveFields(body, "type", "event_id", "session") == nil {
			return false
		}
		session := liveFields(root["session"], "delegation", "triggers")
		if session == nil || !p.validTriggers(session["triggers"]) {
			return false
		}
		if raw := session["delegation"]; raw != nil {
			next, ok := p.backend(raw, bound, true)
			return ok && (next == "" || next == bound && allowed == nil || allowed != nil && allowed(next))
		}
	default:
		// Application commands (including response.create) cannot supply
		// a new session, model or backend configuration on this connection.
		return root["session"] == nil && root["model"] == nil && root["delegation"] == nil
	}
	return true
}
