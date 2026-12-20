package executor

import (
	"testing"
)

func TestDevinStableSessionSurvivesTranslatedPreviousInteraction(t *testing.T) {
	parsed := parseInteractionsPayload([]byte(`{"previous_interaction_id":"one-turn"}`), []byte(`{"session_id":"same-session"}`))
	session, cascade := parsed.sessionID, parsed.cascadeID
	if session != "same-session" || cascade != session {
		t.Fatalf("session=%q, cascade=%q", session, cascade)
	}
}

func TestDevinToolResultsUseCallIDThenPendingOrder(t *testing.T) {
	for _, body := range []string{
		`{"input":[{"type":"function_call","id":"a","name":"tool","arguments":{"i":9007199254740993}},{"type":"function_call","id":"b","name":"tool"},{"type":"function_call","id":"a","name":"tool"},{"type":"function_result","call_id":"b","content":"B"},{"type":"function_result","call_id":"a","content":"A"},{"type":"function_result","content":"next"},{"type":"function_result","call_id":"a","content":"late"}]}`,
		`{"messages":[{"role":"assistant","tool_calls":[{"id":"a","function":{"name":"tool","arguments":{"i":9007199254740993}}},{"id":"b","function":{"name":"tool"}},{"id":"a","function":{"name":"tool"}}]},{"role":"tool","tool_call_id":"b","content":"B"},{"role":"tool","tool_call_id":"a","content":"A"},{"role":"tool","content":"next"},{"role":"tool","tool_call_id":"a","content":"late"}]}`,
	} {
		prompts := parseInteractionsPayload([]byte(body), nil).prompts
		if len(prompts) != 5 || len(prompts[0].ToolCalls) != 3 || prompts[0].ToolCalls[0].Arguments != `{"i":9007199254740993}` {
			t.Fatal("tool transcript lost")
		}
		for i, want := range []string{"b", "a", "a"} {
			p := prompts[i+1]
			if p.Source != 4 || p.ToolCallID != want {
				t.Fatalf("mismatch at %d", i)
			}
		}
		if p := prompts[4]; !p.IsOrphanedTool || p.Source != 1 || p.OriginalToolCallID != "a" {
			t.Fatal("consumed tool ID reused")
		}
	}
}
