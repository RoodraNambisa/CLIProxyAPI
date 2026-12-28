package live

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const (
	// MaxLiveEnvelope bounds both the wire and decoded Live session JSON.
	MaxLiveEnvelope = 256 << 10
	maxLiveSDP      = 64 << 10
)

var errLiveTooLarge = errors.New("Live session JSON or SDP exceeds the size limit")

func readLiveEnvelope(reader io.Reader) ([]byte, error) {
	if reader == nil {
		return nil, io.ErrUnexpectedEOF
	}
	data, err := io.ReadAll(io.LimitReader(reader, MaxLiveEnvelope+1))
	if len(data) > MaxLiveEnvelope {
		return nil, errLiveTooLarge
	}
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(data) || !json.Valid(data) {
		return nil, errors.New("Expected a single Live session JSON object")
	}
	return data, nil
}

// Keep numbers and option values intact. Reject duplicate routing fields,
// including escaped spellings, before looking at either model or SDP.
func liveFields(data []byte, allowed ...string) map[string]json.RawMessage {
	dec := json.NewDecoder(bytes.NewReader(data))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		key, err := dec.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] != nil || (len(allowed) != 0 && !slices.Contains(allowed, name)) {
			return nil
		}
		var value json.RawMessage
		if dec.Decode(&value) != nil {
			return nil
		}
		fields[name] = value
	}
	return fields
}

func liveString(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return s
}

type liveSessionPayload struct {
	session                  map[string]json.RawMessage
	offer, delegation, model string
}

func parseLiveSession(body []byte) (liveSessionPayload, error) {
	var p liveSessionPayload
	root := liveFields(body, "session", "transport")
	transport := liveFields(root["transport"], "type", "sdp")
	p.offer = liveString(transport["sdp"])
	if liveString(transport["type"]) != "webrtc" || strings.TrimSpace(p.offer) == "" {
		return p, errors.New("Project Live requires session and transport with type webrtc and an SDP offer. For Codex OAuth use POST /v1/live.")
	}
	if len(p.offer) > maxLiveSDP {
		return p, errLiveTooLarge
	}
	p.session = liveFields(root["session"], "model", "instructions", "audio", "voice", "language", "standby", "turn_detection", "output_modalities", "max_output_tokens", "truncation", "temperature", "metadata", "delegation", "input", "safety_identifier", "wake_policy", "speech_eagerness", "store", "client", "triggers")
	if !validLiveOptions(p.session) {
		return p, errors.New("Invalid or unsupported Live session options")
	}
	p.model = liveString(p.session["model"])
	if !auth.IsProjectLiveModel(p.model) {
		return p, errors.New("Live sessions require session.model gpt-live-1.1 or gpt-live-1.2")
	}
	if raw := p.session["audio"]; raw != nil {
		audio := liveFields(raw, "input", "output", "voice")
		if audio == nil || (audio["input"] != nil && liveFields(audio["input"], "noise_reduction", "turn_detection", "language") == nil) ||
			(audio["output"] != nil && liveFields(audio["output"], "voice", "speed", "language", "gain_db") == nil) {
			return p, errors.New("Unsupported Live audio option, WebRTC negotiates audio formats through SDP")
		}
	}
	if raw := p.session["delegation"]; raw != nil {
		if !bytes.Equal(raw, []byte("null")) {
			model, ok := projectDelegation(raw, "", false)
			if !ok {
				return p, errors.New("Expected client delegation or a configured Responses backend")
			}
			p.delegation = model
		}
	}
	return p, nil
}

// Updates may omit the model, but cannot select a different project backend.
func liveBackendModel(responses map[string]json.RawMessage, bound string) string {
	if responses == nil {
		return ""
	}
	if rawTools := responses["tools"]; rawTools != nil {
		var tools []json.RawMessage
		if json.Unmarshal(rawTools, &tools) != nil {
			return ""
		}
		for _, tool := range tools {
			if liveString(liveFields(tool, "type")["type"]) != "web_search" {
				return ""
			}
		}
	}
	if choice := responses["tool_choice"]; choice != nil {
		switch liveString(choice) {
		case "auto", "none", "required":
		default:
			return ""
		}
	}
	if responses["model"] == nil {
		return bound
	}
	model := liveString(responses["model"])
	if strings.TrimSpace(model) != model || (bound != "" && model != bound) {
		return ""
	}
	return model
}

func marshalLiveSession(session any, sdp string) ([]byte, error) {
	if len(sdp) > maxLiveSDP {
		return nil, errLiveTooLarge
	}
	body, err := json.Marshal(map[string]any{
		"session":   session,
		"transport": map[string]string{"type": "webrtc", "sdp": sdp},
	})
	if len(body) > MaxLiveEnvelope {
		return nil, errLiveTooLarge
	}
	return body, err
}

func liveSessionAnswer(body []byte) (string, string, bool) {
	root := liveFields(body)
	session, transport := liveFields(root["session"]), liveFields(root["transport"])
	id, answer := liveString(session["id"]), liveString(transport["sdp"])
	if strings.TrimSpace(id) == "" || len(id) > 1024 || liveString(transport["type"]) != "webrtc" || answer == "" || len(answer) > maxLiveSDP {
		return "", "", false
	}
	return id, answer, true
}
