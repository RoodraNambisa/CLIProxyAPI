package live

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A model belongs to one Realtime wire protocol. The separate transcription
// model, when requested, must also be available on that very credential.
type realtimeSelection struct {
	model, protocol, transcriber string
}

func (s realtimeSelection) permitted(h *Handler, ctx context.Context, l *auth.CodexLiveLease) bool {
	return l.Model() == s.model && (s.transcriber == "" || s.transcriber == s.model || h.manager.ProjectTranscriptionAllowed(ctx, l, s.transcriber))
}

func (s realtimeSelection) path() string {
	if s.protocol == registry.RealtimeTranslation {
		return "/realtime/translations"
	}
	return "/realtime"
}

func (s realtimeSelection) socketPath() string {
	if s.protocol == registry.RealtimeTranscription {
		return "/realtime?intent=transcription"
	}
	return s.path() + "?model=" + url.QueryEscape(s.model)
}

func selectProjectSocket(q url.Values, translate bool) (realtimeSelection, bool) {
	for k, values := range q {
		if (k != "model" && k != "intent") || len(values) != 1 || values[0] == "" {
			return realtimeSelection{}, false
		}
	}
	model := q.Get("model")
	protocol := registry.RealtimeConversation
	switch {
	case translate:
		if q.Has("intent") {
			return realtimeSelection{}, false
		}
		protocol = registry.RealtimeTranslation
		if model == "" {
			model = registry.RealtimeTranslateModelID
		}
	case q.Get("intent") == registry.RealtimeTranscription:
		protocol = registry.RealtimeTranscription
		if model == "" {
			model = registry.LiveTranscribeModelID
		}
	case q.Has("intent"):
		return realtimeSelection{}, false
	case model == "":
		model = registry.CodexRealtimeModelID
	case registry.ProjectMediaModel(model).Realtime == registry.RealtimeTranscription:
		protocol = registry.RealtimeTranscription
	}
	return realtimeSelection{model: model, protocol: protocol}, registry.ProjectMediaModel(model).Realtime == protocol
}

func selectProjectSession(session []byte, translation bool) (realtimeSelection, bool) {
	if !json.Valid(session) || !utf8.Valid(session) {
		return realtimeSelection{}, false
	}
	fields := liveFields(session)
	if fields == nil || fields["input_audio_transcription"] != nil {
		return realtimeSelection{}, false
	}
	kind := liveString(fields["type"])
	if fields["type"] != nil && kind == "" {
		return realtimeSelection{}, false
	}
	model := liveString(fields["model"])
	input, ok := inputTranscription(fields)
	if !ok {
		return realtimeSelection{}, false
	}
	switch {
	case translation:
		if kind != "" && kind != registry.RealtimeTranslation {
			return realtimeSelection{}, false
		}
		kind = registry.RealtimeTranslation
	case kind == registry.RealtimeTranscription:
		if fields["model"] != nil {
			return realtimeSelection{}, false
		}
		model = input
	case kind == "" || kind == registry.RealtimeConversation:
		kind = registry.RealtimeConversation
	default:
		return realtimeSelection{}, false
	}
	return realtimeSelection{model: model, protocol: kind, transcriber: input}, model != "" && registry.ProjectMediaModel(model).Realtime == kind
}

func inputTranscription(session map[string]json.RawMessage) (string, bool) {
	f := session
	for _, key := range []string{"audio", "input", "transcription"} {
		raw := f[key]
		if raw == nil || string(raw) == "null" {
			return "", true
		}
		f = liveFields(raw)
		if f == nil {
			return "", false
		}
	}
	model := liveString(f["model"])
	return model, registry.ProjectMediaModel(model).Realtime == registry.RealtimeTranscription
}

// Audio append is by far the most common event. Skip object materialization
// only for a complete two-field frame, never for an ambiguous prefix.
func (s realtimeSelection) allows(data []byte, canTranscribe func(string) bool) bool {
	if !json.Valid(data) || !utf8.Valid(data) {
		return false
	}
	for _, prefix := range []string{`{"type":"input_audio_buffer.append","audio":"`, `{"type":"session.input_audio_buffer.append","audio":"`} {
		if audio, ok := bytes.CutPrefix(data, []byte(prefix)); ok {
			if value, ok := bytes.CutSuffix(audio, []byte(`"}`)); ok && !bytes.ContainsAny(value, `"\`) {
				return true
			}
		}
	}
	root := liveFields(data)
	if root == nil || root["model"] != nil {
		return false
	}
	switch liveString(root["type"]) {
	case "", "session.start", "transcription_session.update":
		return false
	case "session.update":
		if len(data) > MaxLiveEnvelope {
			return false
		}
		session := liveFields(root["session"])
		if session == nil || session["input_audio_transcription"] != nil || session["type"] != nil && liveString(session["type"]) != s.protocol || session["model"] != nil && liveString(session["model"]) != s.model {
			return false
		}
		m, ok := inputTranscription(session)
		return ok && (m == "" || m == s.model || m == s.transcriber || s.protocol != registry.RealtimeTranscription && canTranscribe != nil && canTranscribe(m))
	case "response.create":
		if raw := root["response"]; raw != nil {
			response := liveFields(raw)
			if response == nil || response["model"] != nil {
				return false
			}
		}
	}
	return root["session"] == nil
}
