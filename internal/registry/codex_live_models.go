package registry

const (
	CodexRealtimeModelType = "codex-realtime"
	CodexLiveV3ModelID     = "gpt-live-1.1-codex"
	CodexRealtimeModelID   = "gpt-realtime"
	CodexLiveModelID       = "gpt-live-1-codex"
	CodexRealtime15ModelID = "gpt-realtime-1.5"
)

// GetCodexRealtimeModels supplies routes for enabled native realtime endpoints.
// These are not Responses models and must not inherit Codex prompt templates.
func GetCodexRealtimeModels() []*ModelInfo {
	return []*ModelInfo{
		{ID: CodexLiveV3ModelID, Object: "model", OwnedBy: "openai", Type: CodexRealtimeModelType, DisplayName: "Codex Live 1.1", Description: "Native Codex Live and Realtime endpoints only"},
		{ID: CodexRealtimeModelID, Object: "model", OwnedBy: "openai", Type: CodexRealtimeModelType, DisplayName: "GPT Realtime", Description: "Native Realtime endpoints only"},
		{ID: CodexLiveModelID, Object: "model", OwnedBy: "openai", Type: CodexRealtimeModelType, DisplayName: "Codex Live 1", Description: "Native Codex Live and Realtime endpoints only"},
		{ID: CodexRealtime15ModelID, Object: "model", OwnedBy: "openai", Type: CodexRealtimeModelType, DisplayName: "GPT Realtime 1.5", Description: "Native Realtime endpoints only"},
	}
}
