package test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking/provider/antigravity"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking/provider/gemini"
	"github.com/tidwall/gjson"
)

type generationFixture struct {
	provider thinking.ProviderApplier
	path     string
}

func generationProviders() []generationFixture {
	return []generationFixture{
		{gemini.NewApplier(), "generationConfig"},
		{antigravity.NewApplier(), "request.generationConfig"},
	}
}

func (f generationFixture) request(fields string, size int) []byte {
	body := `{"input":"` + strings.Repeat("x", size) + `","generationConfig":{` + fields + `}}`
	if strings.HasPrefix(f.path, "request.") {
		body = `{"request":` + body + `}`
	}
	return []byte(body)
}

func TestGenerationThinkingFields(t *testing.T) {
	model := &registry.ModelInfo{ID: "test", Thinking: &registry.ThinkingSupport{Levels: []string{"low", "high"}}}
	for _, f := range generationProviders() {
		t.Run(f.path, func(t *testing.T) {
			raw := f.request(`"seed":2,"thinkingConfig":{"thinking_budget":3,"thinkingLevel":"low","thinkingBudget":4,"thinking_level":"low","includeThoughts":false,"include_thoughts":true,"future":{"key":7}}`, 0)
			original := bytes.Clone(raw)
			for _, item := range []struct {
				cfg       thinking.ThinkingConfig
				key, want string
			}{
				{thinking.ThinkingConfig{Mode: thinking.ModeLevel, Level: thinking.LevelHigh}, "thinkingLevel", "high"},
				{thinking.ThinkingConfig{Mode: thinking.ModeAuto, Budget: -1}, "thinkingBudget", "-1"},
				{thinking.ThinkingConfig{Mode: thinking.ModeBudget, Budget: 81}, "thinkingBudget", "81"},
			} {
				result, err := f.provider.Apply(raw, item.cfg, model)
				if err != nil {
					t.Fatal(err)
				}
				settings := gjson.GetBytes(result, f.path)
				node := settings.Get("thinkingConfig")
				if node.Get(item.key).String() != item.want || node.Get("includeThoughts").Type != gjson.False ||
					node.Get("future.key").Int() != 7 || len(node.Map()) != 3 || settings.Get("seed").Int() != 2 {
					t.Errorf("%s: %s", item.cfg.Mode, result)
				}
			}
			disabled, err := f.provider.Apply(raw, thinking.ThinkingConfig{Mode: thinking.ModeNone}, model)
			if err != nil || gjson.GetBytes(disabled, f.path+".thinkingConfig").Exists() {
				t.Errorf("disable: %s, %v", disabled, err)
			}
			if !bytes.Equal(raw, original) {
				t.Fatal("request mutated across attempts")
			}
		})
	}
}

func TestWrappedClaudeGenerationLimits(t *testing.T) {
	f := generationProviders()[1]
	model := &registry.ModelInfo{ID: "claude-test", MaxCompletionTokens: 80, Thinking: &registry.ThinkingSupport{Min: 32}}
	for _, tc := range []struct {
		fields string
		max    int64
		budget string
	}{
		{`"thinkingConfig":{"include_thoughts":true}`, 80, "79"},
		{`"maxOutputTokens":48,"thinkingConfig":{"include_thoughts":true}`, 48, "47"},
		{`"maxOutputTokens":4,"thinkingConfig":{"include_thoughts":true}`, 4, ""},
	} {
		got, err := f.provider.Apply(f.request(tc.fields, 0), thinking.ThinkingConfig{Mode: thinking.ModeBudget, Budget: 99}, model)
		if err != nil {
			t.Fatal(err)
		}
		g := gjson.GetBytes(got, f.path)
		if g.Get("maxOutputTokens").Int() != tc.max || g.Get("thinkingConfig.thinkingBudget").String() != tc.budget || !g.Get("thinkingConfig.includeThoughts").Bool() {
			t.Errorf("limited = %s", got)
		}
	}
}

func BenchmarkGenerationThinking(b *testing.B) {
	model := &registry.ModelInfo{ID: "test", Thinking: &registry.ThinkingSupport{Levels: []string{"low", "high"}}}
	cfg := thinking.ThinkingConfig{Mode: thinking.ModeLevel, Level: thinking.LevelHigh}
	for _, f := range generationProviders() {
		for _, size := range []int{64, 1 << 20} {
			for _, tc := range []struct{ name, fields string }{
				{"insert", `"seed":3`},
				{"replace", `"thinkingConfig":{"include_thoughts":false,"thinking_budget":8,"future":true}`},
			} {
				b.Run(fmt.Sprintf("%s/%s/%d", f.path, tc.name, size), func(b *testing.B) {
					input := f.request(tc.fields, size)
					b.SetBytes(int64(len(input)))
					b.ReportAllocs()
					for b.Loop() {
						if out, err := f.provider.Apply(input, cfg, model); err != nil || len(out) == 0 {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
