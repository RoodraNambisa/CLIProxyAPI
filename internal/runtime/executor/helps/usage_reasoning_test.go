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
	if _, kept := turns.links["r0"]; len(turns.links) != maxUsageTurns || kept {
		t.Fatal("unbounded turn state")
	}
	turns.Remember(&UsageReporter{effort: "high"}, []byte(`{"response":{"id":"baseline"}}`))
	r := &UsageReporter{effort: "auto"}
	turns.Inherit(r, []byte(`{"previous_response_id":"baseline"}`))
	if r.effort != "auto" || r.previousEffort != usage.EffortHigh {
		t.Fatal("inherited a baseline")
	}
}

func TestUsageEscapedConfigurationUpdate(t *testing.T) {
	body := []byte(`{"reasoning":{"effort":"low"},"input":[{"type":"\u0063onfiguration_update","reasoning":{"effort":"high"}}]}`)
	if effort, update := translatedUsageEffort(body, "codex"); effort != "high" || !update {
		t.Fatalf("translated effort=%q update=%v", effort, update)
	}
}

func TestLinkedUsageEffortsStayOnTheirOwnBranch(t *testing.T) {
	var turns CodexUsageTurns
	record := func(id, parent, baseline, change string) usage.Record {
		t.Helper()
		r := NewUsageReporter(t.Context(), "codex", "model", nil)
		body := []byte(fmt.Sprintf(`{"previous_response_id":%q,"reasoning":{"effort":%q},"input":[{"type":"configuration_update","reasoning":{"effort":%q}}]}`, parent, baseline, change))
		r.SetTranslatedReasoningEffort(body, "codex")
		turns.Inherit(r, body)
		turns.Remember(r, []byte(fmt.Sprintf(`{"response":{"id":%q}}`, id)))
		return r.buildRecord(usage.Detail{}, false)
	}
	record("a", "", "low", "")
	if got := record("b", "a", "low", "high"); got.PreviousEffort != usage.EffortLow || got.ReasoningEffort != "high" || got.Execution.EffortSource != usage.SourceUpdate {
		t.Fatalf("new update: %+v", got)
	}
	if got := record("c", "b", "low", ""); got.PreviousEffort != usage.EffortHigh || got.ReasoningEffort != "high" || got.Execution.EffortSource != usage.SourcePreviousResponse {
		t.Fatalf("continued: %+v", got)
	}
	if got := record("d", "a", "xhigh", ""); got.PreviousEffort != usage.EffortLow || got.ReasoningEffort != "xhigh" || got.Execution.EffortSource != usage.SourceTopLevel {
		t.Fatalf("sibling baseline: %+v", got)
	}
	if got := record("e", "c", "low", "high"); got.PreviousEffort != usage.EffortHigh || got.ReasoningEffort != "high" {
		t.Fatalf("repeated update: %+v", got)
	}
	if got := record("f", "unknown", "low", "high"); got.PreviousEffort != usage.EffortUnset {
		t.Fatal("unlinked turn borrowed a prior effort")
	}
	turns = CodexUsageTurns{}
	if got := record("g", "b", "medium", ""); got.PreviousEffort != 0 || got.ReasoningEffort != "medium" {
		t.Fatal("cross-connection effort")
	}
}
