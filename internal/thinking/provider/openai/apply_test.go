package openai

import (
	"bytes"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/tidwall/gjson"
)

func TestOpenAIAutoEffort(t *testing.T) {
	for _, tc := range []struct {
		suffix  string
		dynamic bool
		want    string
	}{
		{"auto", true, "auto"}, {"-1", true, "auto"}, {"auto", false, "medium"}, {"high", true, "high"},
	} {
		body := []byte(`{"reasoning_effort":"low","messages":[{"role":"user","content":"retain"}]}`)
		before := bytes.Clone(body)
		info := &registry.ModelInfo{ID: "configured", Thinking: &registry.ThinkingSupport{Levels: []string{"low", "medium", "high"}, DynamicAllowed: tc.dynamic}}
		got, err := thinking.ApplyThinkingWithModelInfo(body, body, "configured("+tc.suffix+")", "openai", "openai", "openai", info)
		if err != nil || gjson.GetBytes(got, "reasoning_effort").Str != tc.want || !bytes.Equal(body, before) ||
			gjson.GetBytes(got, "messages").Raw != gjson.GetBytes(before, "messages").Raw {
			t.Errorf("suffix=%s dynamic=%t got=%s err=%v", tc.suffix, tc.dynamic, got, err)
		}
	}
}

func TestOpenAIUnchangedEffortReusesHistory(t *testing.T) {
	info := &registry.ModelInfo{ID: "configured", Thinking: &registry.ThinkingSupport{Levels: []string{"high"}, DynamicAllowed: true}}
	for _, config := range []thinking.ThinkingConfig{{Mode: thinking.ModeLevel, Level: thinking.LevelHigh}, {Mode: thinking.ModeAuto, Budget: -1}} {
		effort := "high"
		if config.Mode == thinking.ModeAuto {
			effort = "auto"
		}
		body := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("x", 256<<10) + `"}],"reasoning_effort":"` + effort + `"}`)
		out, err := NewApplier().Apply(body, config, info)
		if err != nil || len(out) != len(body) || &out[0] != &body[0] {
			t.Errorf("unchanged %s effort copied the history", effort)
		}
	}
}
