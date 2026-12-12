package executor

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/gemini"
	"github.com/tidwall/gjson"
)

func TestCodexMessagePhasesAcrossTranslations(t *testing.T) {
	t.Run("early", func(t *testing.T) { checkCodexMessagePhases(t, false) })
	t.Run("late", func(t *testing.T) { checkCodexMessagePhases(t, true) })
}

func checkCodexMessagePhases(t *testing.T, late bool) {
	t.Helper()
	events := []string{
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"message","phase":"commentary","id":"a"}}`,
		`{"type":"response.output_text.delta","item_id":"a","delta":"checking"}`,
		`{"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"a","content":[{"type":"output_text","text":"checking"}]}}`,
		`{"type":"response.output_item.done","output_index":1,"item":{"type":"message","phase":"final_answer","id":"b","content":[{"type":"output_text","text":"answer"}]}}`,
		`{"type":"response.completed","response":{"status":"completed","output":[{"type":"message","id":"a","phase":"commentary","content":[{"type":"output_text","text":"checking"}]},{"type":"message","id":"b","content":[{"type":"output_text","text":"answer"}]},{"type":"message","id":"c","content":[{"type":"output_text","text":"end"}]}]}}`,
	}
	if late {
		events[0] = `{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"a"}}`
		events[1] = `{"type":"response.output_text.delta","item_id":"a","delta":"check"}`
		events[2] = `{"type":"response.output_item.done","output_index":0,"item":{"type":"message","phase":"commentary","id":"a","content":[{"type":"output_text","text":"checking"}]}}`
	}
	var claudeState, geminiState any
	var c, g strings.Builder
	for _, e := range events {
		data := []byte("data: " + e)
		for _, chunk := range claude.ConvertCodexResponseToClaude(t.Context(), "", nil, nil, data, &claudeState) {
			c.Write(chunk)
		}
		for _, chunk := range gemini.ConvertCodexResponseToGemini(t.Context(), "", nil, nil, data, &geminiState) {
			g.Write(chunk)
		}
	}
	for _, output := range []string{c.String(), g.String()} {
		for _, text := range []string{`"checking"`, `"answer"`, `"end"`} {
			if strings.Count(output, text) != 1 {
				t.Fatalf("%s missing or repeated: %s", text, output)
			}
		}
	}
	if !strings.Contains(c.String(), `"thinking":"checking"`) || !strings.Contains(g.String(), `"thought":true,"text":"checking"`) {
		t.Fatal("commentary leaked into final text")
	}
	terminal := []byte(events[len(events)-1])
	if !gjson.GetBytes(gemini.ConvertCodexResponseToGeminiNonStream(t.Context(), "", nil, nil, terminal, nil), "candidates.0.content.parts.0.thought").Bool() || gjson.GetBytes(claude.ConvertCodexResponseToClaudeNonStream(t.Context(), "", nil, nil, terminal, nil), "content.0.thinking").Str != "checking" {
		t.Fatal("non-stream commentary phase lost")
	}
	for _, kind := range []string{"response.cancelled", "response.canceled"} {
		e, ok := codexTerminalStreamError([]byte(`{"type":"` + kind + `"}`))
		if !ok || !e.SkipAuthResult() {
			t.Fatalf("cancellation affected credential: %v", e)
		}
	}
}
