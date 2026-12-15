package thinking_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/thinking/provider/codex"
	"github.com/tidwall/gjson"
)

func TestCodexConfigurationUpdateTimeline(t *testing.T) {
	const history = `{"reasoning":{"effort":"medium"},"input":[ {"type":"message","content":"configuration_update"}, {"type":"configuration_update","reasoning":{"effort":"high"}}, {"type":"function_call","arguments":"{}"}, {"type":"configuration_update","reasoning":{"effort":"disabled"}}, {"type":"message","content":"last"}]}`
	for _, tt := range []struct {
		model, format string
		updates       bool
		effort        string
		size          int
	}{
		{"m", "codex", true, "medium", 5}, {"m", "codex", false, "disabled", 3}, {"m(high)", "codex", true, "high", 3}, {"m", "openai-response", false, "disabled", 3},
	} {
		info := &registry.ModelInfo{ID: "m", Thinking: &registry.ThinkingSupport{Levels: []string{"medium", "high"}, Modes: []string{"persistent"}}, SupportConfigurationUpdate: tt.updates}
		b, err := thinking.ApplyThinkingWithModelInfo([]byte(history), []byte(history), tt.model, "openai-response", tt.format, "codex", info)
		if err != nil || !gjson.ValidBytes(b) || gjson.GetBytes(b, "reasoning.effort").String() != tt.effort || gjson.GetBytes(b, "input.#").Int() != int64(tt.size) || gjson.GetBytes(b, "input.0.content").String() != "configuration_update" {
			t.Fatalf("%+v %s %v", tt, b, err)
		}
	}
}
func TestCodexConfigurationUpdateGuards(t *testing.T) {
	info := &registry.ModelInfo{ID: "m", Thinking: &registry.ThinkingSupport{Levels: []string{"high"}}, SupportConfigurationUpdate: true}
	bad := []byte(`{"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`)
	if _, err := thinking.ApplyThinkingWithModelInfo(bad, nil, "m", "openai-response", "codex", "codex", info); err == nil {
		t.Fatal("invalid update accepted")
	}
	renewal := []byte(`{"input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`)
	if out := thinking.StripOverriddenCodexEffort(renewal); string(out) != string(renewal) {
		t.Fatalf("deadline changed %s", out)
	}
}

func TestCodexCompactUpdatesIgnoreNestedTypes(t *testing.T) {
	for _, body := range []string{
		`{"input":[{"type":"function_call","arguments":{"type":"configuration_update"}}],"reasoning":{"effort":"custom"}}`,
		`{"input":[{"type":"message","content":"\u0063onfiguration_update"}],"reasoning":{"effort":"custom"}}`,
	} {
		out, err := thinking.ApplyThinking([]byte(body), "gpt-5.4", "openai-response", "openai-response", "codex")
		if err != nil || string(out) != body {
			t.Fatalf("unrelated compact input changed: %s, %v", out, err)
		}
	}
}

func TestCodexConfigurationUpdateUsesSelectedEffort(t *testing.T) {
	info := &registry.ModelInfo{ID: "m", Type: "codex", SupportConfigurationUpdate: true,
		Thinking: &registry.ThinkingSupport{Levels: []string{"low", "high", "xhigh"}, Modes: []string{"persistent", "ultra"}}}
	for _, tc := range []struct {
		model, update, root, wantUpdate string
	}{
		{"m", " High ", "disabled", "high"},
		{"m", "auto", "disabled", "low"},
		{"m", "none", "disabled", "low"},
		{"m", "max", "disabled", "xhigh"},
		{"m(auto)", "disabled", "auto", ""},
	} {
		t.Run(tc.model+"/"+tc.update, func(t *testing.T) {
			info.Thinking.DynamicAllowed = tc.model == "m(auto)"
			source := []byte(`{"reasoning":{"effort":"disabled"}}`)
			body := []byte(`{"reasoning":{"effort":"high"},"input":[{"type":"configuration_update","reasoning":{"effort":"` + tc.update + `"}}]}`)
			out, err := thinking.ApplyThinkingWithModelInfo(body, source, tc.model, "openai-response", "codex", "codex", info)
			if err != nil || gjson.GetBytes(out, "reasoning.effort").Str != tc.root || gjson.GetBytes(out, "input.0.reasoning.effort").Str != tc.wantUpdate {
				t.Fatalf("root=%q update=%q expected, got %s, %v", tc.root, tc.wantUpdate, out, err)
			}
		})
	}
}

func TestCodexConfigurationUpdateFoldingOwnsOnlyRequestFields(t *testing.T) {
	const (
		change  = `{"type":"configuration_update","reasoning":{"effort":"disabled"}}`
		message = `{"role":"user","content":"retain","metadata":{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}}`
	)
	info := &registry.ModelInfo{ID: "m", Thinking: &registry.ThinkingSupport{Levels: []string{"high"}, Modes: []string{"persistent"}}}
	for _, raw := range []string{
		` { "input" : [ ` + change + ` , ` + message + ` ], "other":9007199254740993 } `,
		`{"reasoning":{"effort":"high","context":"all_turns"},"input":[` + message + `,` + change + `],"other":9007199254740993}`,
		`{"other":9007199254740993,"inp\u0075t":[` + change + `,` + message + `,` + change + `],"rea\u0073oning":{"context":"all_turns"}}`,
	} {
		body := []byte(raw)
		out, err := thinking.ApplyThinkingWithModelInfo(body, body, "m", "codex", "codex", "codex", info)
		if err != nil || !bytes.Equal(body, []byte(raw)) || !gjson.ValidBytes(out) {
			t.Fatalf("invalid fold or changed source: %s, %v", out, err)
		}
		clear(body)
		got := gjson.ParseBytes(out)
		if got.Get("reasoning.effort").Str != "disabled" || got.Get("input.#").Int() != 1 || got.Get("input.0").Raw != message ||
			got.Get("other").Raw != "9007199254740993" || got.Get("reasoning.context").Raw != gjson.Get(raw, "reasoning.context").Raw {
			t.Fatalf("changed unrelated data or retained mutable source: %s", out)
		}
	}
}

func TestCodexConfigurationUpdateRenewalResetsFoldedEffort(t *testing.T) {
	const (
		disabled = `{"type":"configuration_update","reasoning":{"effort":"disabled"}}`
		high     = `{"type":"configuration_update","reasoning":{"effort":"high"}}`
		tool     = `{"type":"function_call_output","call_id":"call_1","output":{"type":"configuration_update","reasoning":{"effort":"keep"}}}`
		renewal  = `{"type":"configuration\u005fupdate","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"extra":9007199254740993}`
		retained = tool + "," + renewal
	)
	for _, tc := range []struct {
		name, timeline, wantInput, wantEffort string
		native                                bool
	}{
		{"disabled", disabled + "," + retained, retained, "", false},
		{"high", high + "," + retained, retained, "", false},
		{"renewal only", retained, retained, "", false},
		{"later choice", disabled + "," + retained + "," + high, retained, "high", false},
		{"native", disabled + "," + retained, disabled + "," + retained, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &registry.ModelInfo{ID: "m", SupportConfigurationUpdate: tc.native,
				Thinking: &registry.ThinkingSupport{Levels: []string{"low", "high"}}}
			if tc.native {
				info.Thinking.Modes = []string{"persistent"}
			}
			raw := `{"reasoning":{"context":"all_turns"},"input":[` + tc.timeline + `]}`
			body := []byte(raw)
			source := body
			if tc.name == "renewal only" {
				source = []byte(`{"reasoning":{"effort":"low"}}`)
			}
			for _, target := range []string{"codex", "openai-response"} {
				out, err := thinking.ApplyThinkingWithModelInfo(body, source, "m", "openai-response", target, "codex", info)
				if err != nil {
					t.Fatalf("%s: %v", target, err)
				}
				got := gjson.ParseBytes(out)
				effort := got.Get("reasoning.effort")
				if effort.Exists() != (tc.wantEffort != "") || effort.Str != tc.wantEffort ||
					got.Get("input").Raw != "["+tc.wantInput+"]" || got.Get("reasoning.context").Str != "all_turns" ||
					!gjson.ValidBytes(out) || string(body) != raw {
					t.Fatalf("%s: incorrect renewal fold: %s", target, out)
				}
			}
		})
	}
}

func BenchmarkCodexWorkModeTimeline(b *testing.B) {
	body := []byte(`{"reasoning":{"effort":"high"},"input":[{"role":"user","content":"` + strings.Repeat("x", 1<<20) + `"},{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`)
	for _, tc := range []struct {
		name, target string
		native       bool
	}{
		{"native", "codex", true},
		{"compact", "openai-response", true},
		{"fold", "codex", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			info := &registry.ModelInfo{ID: "m", SupportConfigurationUpdate: tc.native,
				Thinking: &registry.ThinkingSupport{Levels: []string{"high"}, Modes: []string{"persistent"}}}
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				out, err := thinking.ApplyCodexCatalogThinking(body, "m", "openai-response", tc.target, info, thinking.SummaryConfig{})
				if err != nil || tc.native && &out[0] != &body[0] {
					b.Fatal("unexpected timeline error or copy")
				}
			}
		})
	}
}
