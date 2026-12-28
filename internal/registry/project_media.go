package registry

import "strings"

// ProjectMediaCapability describes protocol support only. Access still
// requires an enabled endpoint and a project credential naming the model.
type ProjectMediaCapability struct {
	ID            string `json:"id"`
	Realtime      string `json:"realtime,omitempty"`
	Transcription bool   `json:"transcription,omitempty"`
	Translation   bool   `json:"translation,omitempty"`
	Speech        bool   `json:"speech,omitempty"`
}

const RealtimeConversation = "realtime"

func (p ProjectMediaCapability) Audio() bool { return p.Transcription || p.Translation || p.Speech }

var projectAudioModels = [...]ProjectMediaCapability{
	{ID: "gpt-transcribe", Realtime: RealtimeTranscription, Transcription: true},
	{ID: "whisper-1", Transcription: true, Translation: true},
	{ID: "gpt-4o-transcribe", Transcription: true},
	{ID: "gpt-4o-mini-transcribe", Transcription: true},
	{ID: "gpt-4o-mini-transcribe-2025-03-20", Transcription: true},
	{ID: "gpt-4o-mini-transcribe-2025-12-15", Transcription: true},
	{ID: "gpt-4o-transcribe-diarize", Transcription: true},
	{ID: "tts-1", Speech: true},
	{ID: "tts-1-hd", Speech: true},
	{ID: "gpt-4o-mini-tts", Speech: true},
	{ID: "gpt-4o-mini-tts-2025-03-20", Speech: true},
	{ID: "gpt-4o-mini-tts-2025-12-15", Speech: true},
}

// Shared model names never inherit Codex protocol aliases or OAuth-only
// transport restrictions. Project Live has its own session protocol.
func ProjectMediaModel(id string) ProjectMediaCapability {
	for _, m := range projectAudioModels {
		if m.ID == id {
			return m
		}
	}
	m := CodexRealtimeModel(id)
	switch {
	case m.Protocol != "":
		return ProjectMediaCapability{ID: m.ID, Realtime: m.Protocol}
	case m.WebSocket && strings.HasPrefix(m.ID, "gpt-realtime"):
		return ProjectMediaCapability{ID: m.ID, Realtime: RealtimeConversation}
	}
	return ProjectMediaCapability{}
}

func ProjectMediaCapabilities() []ProjectMediaCapability {
	out := append([]ProjectMediaCapability(nil), projectAudioModels[:]...)
	for _, m := range CodexRealtimeCapabilities() {
		if p := ProjectMediaModel(m.ID); p.ID != "" {
			out = append(out, p)
		}
	}
	return out
}

func IsNativeAudioModel(id string) bool {
	if IsCodexRealtimeModel(id) {
		return true
	}
	for i := range projectAudioModels {
		if projectAudioModels[i].ID == id {
			return true
		}
	}
	return false
}
