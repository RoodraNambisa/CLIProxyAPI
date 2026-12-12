package thinking

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"testing"
)

func TestPersistentWireEffortRequiresNativeDeclaredMode(t *testing.T) {
	info := &registry.ModelInfo{ID: "astra-test", Thinking: &registry.ThinkingSupport{Levels: []string{"low", "high"}, Modes: []string{"persistent", "ultra"}}}
	for _, tt := range []struct {
		from, level   string
		suffix, valid bool
	}{
		{"openai-response", "disabled", false, true}, {"openai", "disabled", false, false}, {"openai-response", "disabled", true, false}, {"openai-response", "persistent", false, false}, {"openai-response", "ultra", false, false},
	} {
		c, err := ValidateConfig(ThinkingConfig{Mode: ModeLevel, Level: ThinkingLevel(tt.level)}, info, tt.from, "codex", tt.suffix)
		if (err == nil) != tt.valid || tt.valid && (c.Mode != ModeLevel || c.Level != "disabled") {
			t.Errorf("%+v: %#v %v", tt, c, err)
		}
	}
	info.Thinking.Modes = nil
	if _, err := ValidateConfig(ThinkingConfig{Mode: ModeLevel, Level: "disabled"}, info, "openai-response", "codex", false); err == nil {
		t.Fatal("undeclared persistent effort accepted")
	}
}
