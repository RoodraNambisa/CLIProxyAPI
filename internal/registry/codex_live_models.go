package registry

import (
	"cmp"
	"slices"
)

const (
	LiveTranscribeModelID    = "gpt-live-transcribe"
	RealtimeWhisperModelID   = "gpt-realtime-whisper"
	RealtimeTranslateModelID = "gpt-realtime-translate"
	RealtimeTranscription    = "transcription"
	RealtimeTranslation      = "translation"
	CodexRealtimeModelType   = "codex-realtime"
	CodexLiveV3ModelID       = "gpt-live-1.1-codex"
	CodexRealtimeModelID     = "gpt-realtime"
	CodexLiveModelID         = "gpt-live-1-codex"
	CodexRealtime15ModelID   = "gpt-realtime-1.5"
)

// CodexRealtimeCapability describes new OAuth connections. A WebSocket
// attached to an existing WebRTC call does not start a new connection here.
// The optional model fields name the two legacy transport aliases.
type CodexRealtimeCapability struct {
	ID             string `json:"id"`
	WebRTC         bool   `json:"webrtc"`
	WebSocket      bool   `json:"websocket"`
	Protocol       string `json:"protocol,omitempty"`
	WebRTCModel    string `json:"webrtc_model,omitempty"`
	WebSocketModel string `json:"websocket_model,omitempty"`
}

type codexRealtimeModel struct {
	name string
	CodexRealtimeCapability
}

func liveModel(id, name string) codexRealtimeModel {
	return codexRealtimeModel{name, CodexRealtimeCapability{ID: id, WebRTC: true}}
}

func realtimeModel(id, name string) codexRealtimeModel {
	return codexRealtimeModel{name, CodexRealtimeCapability{ID: id, WebRTC: true, WebSocket: true}}
}

func speechModel(id, name, protocol string) codexRealtimeModel {
	return codexRealtimeModel{name, CodexRealtimeCapability{ID: id, WebSocket: true, Protocol: protocol}}
}

// The service can resolve aliases internally without reporting the actual
// model used for a session. Never infer capabilities from a string prefix.
var codexRealtimeModels = [...]codexRealtimeModel{
	speechModel(LiveTranscribeModelID, "GPT Live Transcribe", RealtimeTranscription),
	speechModel(RealtimeWhisperModelID, "GPT Realtime Whisper", RealtimeTranscription),
	speechModel(RealtimeTranslateModelID, "GPT Realtime Translate", RealtimeTranslation),
	liveModel(CodexLiveV3ModelID, "Codex Live 1.1"),
	{"GPT Realtime", CodexRealtimeCapability{ID: CodexRealtimeModelID, WebRTC: true, WebSocket: true, WebRTCModel: CodexLiveModelID}},
	{"Codex Live 1", CodexRealtimeCapability{ID: CodexLiveModelID, WebRTC: true, WebSocket: true, WebSocketModel: CodexRealtimeModelID}},
	realtimeModel(CodexRealtime15ModelID, "GPT Realtime 1.5"),
	liveModel("gpt-live-1", "GPT Live 1"),
	liveModel("gpt-live-1.1", "GPT Live 1.1"),
	liveModel("gpt-live-1.2", "GPT Live 1.2"),
	liveModel("gpt-live-1.2-codex", "Codex Live 1.2"),
	realtimeModel("gpt-realtime-mini", "GPT Realtime mini"),
	realtimeModel("gpt-realtime-2", "GPT Realtime 2"),
	realtimeModel("gpt-realtime-2.1", "GPT Realtime 2.1"),
	realtimeModel("gpt-realtime-2.1-mini", "GPT Realtime 2.1 mini"),
	realtimeModel("gpt-realtime-2025-08-28", "GPT Realtime (2025-08-28)"),
	realtimeModel("gpt-realtime-mini-2025-12-15", "GPT Realtime mini (2025-12-15)"),
}

// CodexRealtimeModel returns the capabilities of a resolved upstream ID.
// The zero value has no supported transports.
func CodexRealtimeModel(id string) CodexRealtimeCapability {
	for i := range codexRealtimeModels {
		if codexRealtimeModels[i].ID == id {
			return codexRealtimeModels[i].CodexRealtimeCapability
		}
	}
	return CodexRealtimeCapability{}
}

// CodexRealtimeCapabilities reports protocol support, not account availability.
func CodexRealtimeCapabilities() []CodexRealtimeCapability {
	out := make([]CodexRealtimeCapability, len(codexRealtimeModels))
	for i, model := range codexRealtimeModels {
		out[i] = model.CodexRealtimeCapability
	}
	// Group model families for display without changing alias precedence.
	slices.SortFunc(out, func(a, b CodexRealtimeCapability) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// IsCodexRealtimeModel matches resolved built-in names, not arbitrary aliases.
func IsCodexRealtimeModel(id string) bool {
	for i := range codexRealtimeModels {
		if codexRealtimeModels[i].ID == id {
			return true
		}
	}
	return false
}

// GetCodexRealtimeModels returns independent records for per-credential aliases
// and prefixes. These routes must not inherit Responses prompt templates.
func GetCodexRealtimeModels() []*ModelInfo {
	models := make([]*ModelInfo, 0, len(codexRealtimeModels))
	for _, model := range codexRealtimeModels {
		description := "Codex OAuth WebRTC"
		if model.Protocol != "" {
			description = "Codex OAuth WebSocket " + model.Protocol
		} else if model.WebSocketModel != "" {
			description += " or WebSocket via " + model.WebSocketModel
		} else if model.WebSocket {
			description += " or Realtime WebSocket"
		}
		models = append(models, &ModelInfo{
			ID: model.ID, Object: "model", OwnedBy: "openai", Type: CodexRealtimeModelType,
			DisplayName: model.name, Description: description,
		})
	}
	return models
}
