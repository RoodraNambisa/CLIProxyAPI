package helps

import (
	"bytes"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func TestPayloadThinkingDefaultsRespectPublicDeadline(t *testing.T) {
	const (
		start   = `{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`
		update  = `{"type":"configuration\u005fupdate","reasoning":{"experimental":{"persistent":{"dead\u006cine":"24h"}}}}`
		renewal = `{"input":[{"type":"configuration_update","reasoning":{"effort":"high"}},` + update + `]}`
	)
	models := []config.PayloadModelRule{{Name: "m"}}
	for _, tc := range []struct {
		name, protocol, root, body, original, path string
		wantDefault                                bool
	}{
		{"root", "codex", "", start, "", "reasoning.effort", false},
		{"native timeline", "codex", "", renewal, "", "reasoning.effort", false},
		{"renewal", "openai-response", "", renewal, "", "reasoning.effort", false},
		{"working deadline", "openai-response", "", start, `{"input":[]}`, "reasoning.effort", false},
		{"original deadline", "codex", "", `{"input":[]}`, renewal, "reasoning.effort", false},
		{"wrapped", "codex", "request", `{"request":` + renewal + `}`, "", ":reasoning.:effort", false},
		{"nested tool data", "codex", "", `{"input":[{"type":"function_call_output","output":` + update + `}]}`, "", "reasoning.effort", true},
		{"unknown deadline", "openai-response", "", `{"reasoning":{"experimental":{"persistent":{"deadline":"1h"}}}}`, "", "reasoning.effort", true},
		{"stored parent and clock", "openai-response", "", `{"previous_response_id":"resp_prev","tools":[{"type":"clock"}]}`, "", "reasoning.effort", true},
		{"ordinary update", "codex", "", `{"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]}`, "", "reasoning.effort", true},
		{"chat", "openai", "", start, "", "reasoning_effort", true},
	} {
		for _, raw := range []bool{false, true} {
			kind := "default"
			cfg := &config.Config{}
			if raw {
				kind = "default-raw"
				cfg.Payload.DefaultRaw = []config.PayloadRule{{Models: models, Params: map[string]any{tc.path: `"medium"`, "reasoning.summary": `"auto"`}}}
			} else {
				cfg.Payload.Default = []config.PayloadRule{{Models: models, Params: map[string]any{tc.path: "medium", "reasoning.summary": "auto"}}}
			}
			t.Run(tc.name+"/"+kind, func(t *testing.T) {
				body, original := []byte(tc.body), []byte(tc.original)
				out, authority := ApplyPayloadConfigWithThinkingAuthority(cfg, "m", tc.protocol, tc.root, body, original, "")
				field := "reasoning.effort"
				if tc.protocol == "openai" {
					field = "reasoning_effort"
				}
				effort := gjson.GetBytes(out, buildPayloadPath(tc.root, field))
				if effort.Exists() != tc.wantDefault || authority.Effort != tc.wantDefault || !authority.Summary ||
					gjson.GetBytes(out, buildPayloadPath(tc.root, "reasoning.summary")).Str != "auto" {
					t.Fatalf("effort=%q authority=%+v, want effort default=%t and summary", effort.Str, authority, tc.wantDefault)
				}
				if string(body) != tc.body || string(original) != tc.original {
					t.Fatal("mutated request or baseline")
				}
				if tc.protocol == "codex" && tc.root == "" && !tc.wantDefault {
					codex := ApplyCodexPayloadConfigForSource(cfg, true, "m", "codex", "openai-response", body, original, "")
					if gjson.GetBytes(codex, "reasoning.effort").Exists() || gjson.GetBytes(codex, "input").Raw != gjson.GetBytes(body, "input").Raw {
						t.Fatal("Codex default changed effort or history")
					}
				}
			})
		}
	}
}

func TestPayloadPublicDeadlineLargeHistory(t *testing.T) {
	raw := `{"input":[{"role":"user","content":"` + strings.Repeat("x", 256<<10) +
		`"},{"type":"configuration\u005fupdate","reasoning":{"experimental":{"persistent":{"dead\u006cine":"2\u0034h"}}}}]}`
	body := []byte(raw)
	models := []config.PayloadModelRule{{Name: "*"}}
	cfg := &config.Config{Payload: config.PayloadConfig{
		Default:    []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning.effort": "medium"}}},
		DefaultRaw: []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning.effort": `"high"`}}},
	}}
	out, authority := ApplyPayloadConfigWithThinkingAuthority(cfg, "m", "openai-response", "", body, body, "")
	if authority != (PayloadThinkingAuthority{}) || len(out) != len(body) || &out[0] != &body[0] || string(body) != raw {
		t.Fatal("skipped defaults should leave the escaped renewal and request buffer intact")
	}
}

func TestPayloadPublicRenewalKeepsExplicitRules(t *testing.T) {
	const body = `{"input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`
	models := []config.PayloadModelRule{{Name: "m"}}
	for _, policy := range []string{"default-parent", "override", "filter"} {
		t.Run(policy, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Payload.DefaultRaw = []config.PayloadRule{{Models: models, Params: map[string]any{
				"reasoning": `{"effort":"medium"}`, "metadata.keep": `true`,
			}}}
			want := ""
			switch policy {
			case "override":
				want = "high"
				cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning.effort": want}}}
			case "filter":
				cfg.Payload.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{"reasoning.effort"}}}
			}
			out, authority := ApplyPayloadConfigWithThinkingAuthority(cfg, "m", "openai-response", "", []byte(body), nil, "")
			if authority.Effort != (policy != "default-parent") || authority.Summary ||
				gjson.GetBytes(out, "reasoning.effort").Str != want || !gjson.GetBytes(out, "metadata.keep").Bool() ||
				gjson.GetBytes(out, "input").Raw != gjson.Get(body, "input").Raw {
				t.Fatalf("incorrect policy: authority=%+v, effort=%q", authority, gjson.GetBytes(out, "reasoning.effort").Str)
			}
		})
	}
}

func TestCodexPayloadPreservesExplicitTimelineAddedByOverride(t *testing.T) {
	const timeline = `[{"type":"configuration_update","reasoning":{"effort":"high"}}]`
	cfg := &config.Config{Payload: config.PayloadConfig{OverrideRaw: []config.PayloadRule{{
		Models: []config.PayloadModelRule{{Name: "*"}},
		Params: map[string]any{"reasoning.effort": `"low"`, "input": timeline},
	}}}}
	out := ApplyCodexPayloadConfig(cfg, true, "m", "codex", []byte(`{"input":[]}`), nil, "")
	if gjson.GetBytes(out, "reasoning.effort").Str != "low" || gjson.GetBytes(out, "input").Raw != timeline {
		t.Fatal("explicit override lost its own timeline")
	}
}

func TestPayloadThinkingAuthorityUsesActualFieldRole(t *testing.T) {
	for _, tc := range []struct {
		name, protocol, body, path string
		value                      any
		filter, want               bool
	}{
		{"same-effort", "openai", `{"reasoning_effort":"low"}`, "reasoning_effort", "low", false, true},
		{"empty-filter", "openai", `{}`, "reasoning_effort", nil, true, true},
		{"parent-replace", "openai-response", `{"reasoning":{"effort":"low"}}`, "reasoning", map[string]any{"summary": "auto"}, false, true},
		{"empty-parent-filter", "openai-response", `{}`, "reasoning", nil, true, true},
		{"summary-only", "openai-response", `{"reasoning":{"effort":"low"}}`, "reasoning.summary", "auto", false, false},
		{"business-json", "openai", `{}`, "tools.0.function.parameters.reasoning_effort", "low", false, false},
		{"escaped-name", "openai", `{"reasoning_effort":"low"}`, `reasoning_\effort`, "low", false, true},
		{"forced-key", "openai-response", `{"reasoning":{"effort":"low"}}`, ":reasoning.:effort", "low", false, true},
		{"literal-dot", "openai-response", `{"reasoning":{"effort":"low"},"reasoning.effort":"low"}`, `reasoning\.effort`, "low", false, false},
		{"wildcard-effort-first", "openai", `{"reasoning_effort":"low","reasoning_extra":"low"}`, "reasoning_*", "low", false, true},
		{"wildcard-business-first", "openai", `{"reasoning_extra":"low","reasoning_effort":"low"}`, "reasoning_*", "low", false, false},
		{"wildcard-nested", "openai-response", `{"reasoning":{"effort":"low"}}`, "reason*.effort", "low", false, true},
		{"absent-child-filter", "openai-response", `{"reasoning":{"effort":"low"}}`, "reasoning.effort.absent", nil, true, false},
		{"changed-child", "openai-response", `{"reasoning":{"effort":{"value":"low"}}}`, "reasoning.effort.value", "high", false, true},
		{"same-child", "openai-response", `{"reasoning":{"effort":{"value":"low"}}}`, "reasoning.effort.value", "low", false, true},
		{"unknown-protocol", "other", `{"reasoning_effort":"low"}`, "reasoning_effort", "high", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			models := []config.PayloadModelRule{{Name: "upstream"}}
			if tc.filter {
				cfg.Payload.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{tc.path}}}
			} else {
				cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{tc.path: tc.value}}}
			}
			body := []byte(tc.body)
			out, got := ApplyPayloadConfigWithThinkingAuthority(cfg, "upstream", tc.protocol, "", body, body, "")
			if got.Effort != tc.want || !bytes.Equal(out, ApplyPayloadConfigWithRoot(cfg, "upstream", tc.protocol, "", body, body, "")) {
				t.Fatalf("thinking authority = %t, want %t", got.Effort, tc.want)
			}
		})
	}
}

func TestPayloadThinkingAuthoritySeparatesSummaryFromEffort(t *testing.T) {
	for _, tc := range []struct {
		name, protocol, body, path string
		value                      any
		filter                     bool
		want                       PayloadThinkingAuthority
	}{
		{"absent exclusion filter", "openai", `{}`, "reasoning.exclude", nil, true, PayloadThinkingAuthority{Summary: true}},
		{"absent include filter", "openai", `{}`, "include_reasoning", nil, true, PayloadThinkingAuthority{Summary: true}},
		{"absent summary filter", "openai-response", `{}`, "reasoning.summary", nil, true, PayloadThinkingAuthority{Summary: true}},
		{"summary same value", "openai-response", `{"reasoning":{"summary":"auto"}}`, "reasoning.summary", "auto", false, PayloadThinkingAuthority{Summary: true}},
		{"effort only", "openai-response", `{}`, "reasoning.effort", "high", false, PayloadThinkingAuthority{Effort: true}},
		{"parent controls both", "openai-response", `{}`, "reasoning", map[string]any{"effort": "high"}, false, PayloadThinkingAuthority{Effort: true, Summary: true}},
		{"chat effort independent", "openai", `{}`, "reasoning_effort", "high", false, PayloadThinkingAuthority{Effort: true}},
		{"business JSON independent", "openai-response", `{}`, "tools.0.parameters.reasoning.summary", "auto", false, PayloadThinkingAuthority{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			models := []config.PayloadModelRule{{Name: "upstream"}}
			cfg := &config.Config{}
			if tc.filter {
				cfg.Payload.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{tc.path}}}
			} else {
				cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{tc.path: tc.value}}}
			}
			body := []byte(tc.body)
			_, got := ApplyPayloadConfigWithThinkingAuthority(cfg, "upstream", tc.protocol, "", body, body, "")
			if got != tc.want {
				t.Fatalf("authority=%+v want=%+v", got, tc.want)
			}
		})
	}
}
