package helps

import (
	"fmt"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageEffortSourceAndModes(t *testing.T) {
	for _, tc := range []struct{ provider, body, effort, mode string }{
		{"codex", `{"reasoning":{"effort":"high"},"input":[{"type":"configuration_update","reasoning":{"effort":"ultra"}},{"type":"configuration_update","reasoning":{"effort":null}}]}`, "", "ultra"},
		{"codex", `{"reasoning":{"effort":"disabled"}}`, "", "persistent"},
		{"codex", `{"reasoning":{"effort":"none"}}`, "none", ""},
		{"claude", `{"thinking":{"type":"disabled"}}`, "none", ""},
		{"gemini", `{"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}}}`, "high", ""},
		{"openai", `{"reasoning_effort":"medium"}`, "medium", ""},
		{"codex", `{"input":[{"role":"user","content":"configuration_update","reasoning":{"effort":"low"}}]}`, "", ""},
	} {
		r := NewUsageReporter(t.Context(), tc.provider, "fixture", nil)
		r.SetRequestServiceTierFromPayload([]byte(tc.body))
		got := r.buildRecord(usage.Detail{}, false)
		if got.ReasoningEffort != tc.effort || got.WorkMode != tc.mode {
			t.Errorf("%s: %s %s", tc.body, got.ReasoningEffort, got.WorkMode)
		}
	}
}

func TestUsageTurnsBoundedAndNoBaselineInheritance(t *testing.T) {
	var turns CodexUsageTurns
	for i := range maxUsageTurns + 1 {
		turns.Remember(&UsageReporter{effort: "low", effortUpdate: true}, []byte(fmt.Sprintf(`{"response":{"id":"r%d"}}`, i)))
	}
	if len(turns.updates) != maxUsageTurns || turns.updates["r0"] != "" {
		t.Fatal("unbounded turn state")
	}
	turns.Remember(&UsageReporter{effort: "high"}, []byte(`{"response":{"id":"baseline"}}`))
	r := &UsageReporter{effort: "auto"}
	turns.Inherit(r, []byte(`{"previous_response_id":"baseline"}`))
	if r.effort != "auto" {
		t.Fatal("inherited a baseline")
	}
}

func TestUsageEscapedConfigurationUpdate(t *testing.T) {
	body := []byte(`{"reasoning":{"effort":"low"},"input":[{"type":"\u0063onfiguration_update","reasoning":{"effort":"high"}}]}`)
	if effort, update := translatedUsageEffort(body, "codex"); effort != "high" || !update {
		t.Fatalf("translated effort=%q update=%v", effort, update)
	}
}
