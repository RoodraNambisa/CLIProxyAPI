package registry

import "testing"

func TestCodexRealtimeCatalog(t *testing.T) {
	// Pin the accepted request names independently of the registration table.
	want := []string{
		"gpt-live-1", "gpt-live-1-codex", "gpt-live-1.1", "gpt-live-1.1-codex",
		"gpt-live-1.2", "gpt-live-1.2-codex", "gpt-realtime", "gpt-realtime-mini",
		"gpt-realtime-1.5", "gpt-realtime-2", "gpt-realtime-2.1", "gpt-realtime-2.1-mini",
		"gpt-realtime-2025-08-28", "gpt-realtime-mini-2025-12-15",
	}
	seen := make(map[string]bool)
	for _, info := range GetCodexRealtimeModels() {
		if seen[info.ID] || info.Type != CodexRealtimeModelType || info.Object != "model" || info.DisplayName == "" {
			t.Fatalf("incorrect or duplicate native model %q", info.ID)
		}
		seen[info.ID] = true
		info.ID = "custom-alias"
	}
	if len(seen) != len(want) {
		t.Fatalf("expected %d names, got %v", len(want), seen)
	}
	for _, name := range want {
		if !seen[name] || !IsCodexRealtimeModel(name) {
			t.Errorf("missing realtime model %s", name)
		}
	}
	for _, info := range GetCodexRealtimeModels() {
		if !seen[info.ID] {
			t.Errorf("credential alias changed another registration to %q", info.ID)
		}
	}
}
