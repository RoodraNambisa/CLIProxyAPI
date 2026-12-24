package interactions

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/tidwall/gjson"
)

func TestInteractionsPreservesOriginalAndUnrelatedFields(t *testing.T) {
	source := []byte(`{"input":[{"text":"sample"}],"generation_config":{"other":7,"thinkingSummaries":"none","thinking_config":{"includeThoughts":true},"thinkingLevel":"high"},"generationConfig":{"keep":8,"thinkingLevel":"low"},"reasoning":{"summary":"auto"}}`)
	original := bytes.Clone(source)
	for _, tc := range []struct {
		config         thinking.ThinkingConfig
		level, summary string
	}{
		{thinking.ThinkingConfig{Mode: thinking.ModeNone}, "", ""},
		{thinking.ThinkingConfig{Mode: thinking.ModeLevel, Level: thinking.LevelMax}, "high", "none"},
		{thinking.ThinkingConfig{Mode: thinking.ModeAuto, Budget: -1}, "", "none"},
		{thinking.ThinkingConfig{Mode: thinking.ModeBudget}, "", "none"},
	} {
		body, err := NewApplier().Apply(source, tc.config, nil)
		if err != nil {
			t.Fatal(err)
		}
		fields := gjson.GetBytes(body, "generation_config")
		if fields.Get("thinking_level").String() != tc.level || fields.Get("thinking_summaries").String() != tc.summary ||
			fields.Get("other").Int() != 7 || fields.Get("thinking_config").Exists() || fields.Get("thinkingSummaries").Exists() || fields.Get("thinkingLevel").Exists() ||
			gjson.GetBytes(body, "generationConfig").Raw != `{"keep":8}` || gjson.GetBytes(body, "input.0.text").String() != "sample" {
			t.Fatalf("mode %s: %s", tc.config.Mode, body)
		}
	}
	if !bytes.Equal(source, original) {
		t.Fatal("input modified")
	}
}

func BenchmarkInteractionsFields(b *testing.B) {
	applier := NewApplier()
	cfg := thinking.ThinkingConfig{Mode: thinking.ModeLevel, Level: thinking.LevelHigh}
	for _, size := range []int{64, 1 << 20} {
		for _, tc := range []struct{ name, fields string }{
			{"empty", `"seed":2`},
			{"override", `"thinking_config":{"includeThoughts":false},"thinking_budget":32`},
		} {
			b.Run(fmt.Sprintf("%s/%d", tc.name, size), func(b *testing.B) {
				body := []byte(`{"input":"` + strings.Repeat("x", size) + `","generation_config":{` + tc.fields + `}}`)
				b.ReportAllocs()
				b.SetBytes(int64(len(body)))
				for b.Loop() {
					if got, err := applier.Apply(body, cfg, nil); err != nil || len(got) == 0 {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
