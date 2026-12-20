package registry

const (
	CodexRealtimeModelType = "codex-realtime"
	CodexLiveV3ModelID     = "gpt-live-1.1-codex"
	CodexRealtimeModelID   = "gpt-realtime"
	CodexLiveModelID       = "gpt-live-1-codex"
	CodexRealtime15ModelID = "gpt-realtime-1.5"
)

// These are accepted OAuth transport names. The service may resolve aliases
// internally without reporting the actual model used for a session.
var codexRealtimeModels = [...]struct{ id, name string }{
	{CodexLiveV3ModelID, "Codex Live 1.1"},
	{CodexRealtimeModelID, "GPT Realtime"},
	{CodexLiveModelID, "Codex Live 1"},
	{CodexRealtime15ModelID, "GPT Realtime 1.5"},
	{"gpt-live-1", "GPT Live 1"},
	{"gpt-live-1.1", "GPT Live 1.1"},
	{"gpt-live-1.2", "GPT Live 1.2"},
	{"gpt-live-1.2-codex", "Codex Live 1.2"},
	{"gpt-realtime-mini", "GPT Realtime mini"},
	{"gpt-realtime-2", "GPT Realtime 2"},
	{"gpt-realtime-2.1", "GPT Realtime 2.1"},
	{"gpt-realtime-2.1-mini", "GPT Realtime 2.1 mini"},
	{"gpt-realtime-2025-08-28", "GPT Realtime (2025-08-28)"},
	{"gpt-realtime-mini-2025-12-15", "GPT Realtime mini (2025-12-15)"},
}

// IsCodexRealtimeModel matches resolved built-in names, not arbitrary aliases.
func IsCodexRealtimeModel(id string) bool {
	for _, model := range codexRealtimeModels {
		if model.id == id {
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
		models = append(models, &ModelInfo{
			ID: model.id, Object: "model", OwnedBy: "openai", Type: CodexRealtimeModelType,
			DisplayName: model.name, Description: "Native Codex Live and Realtime endpoints only",
		})
	}
	return models
}
