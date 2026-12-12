package helps

import (
	"bytes"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func replacementFixture(target config.PayloadReplaceTarget, steps ...config.PayloadReplacement) *config.Config {
	cfg := &config.Config{Payload: config.PayloadConfig{Replace: []config.PayloadReplaceRule{{Models: []config.PayloadModelRule{{Name: "alias", FromProtocol: "responses"}}, Target: target, Replacements: steps}}}}
	cfg.SanitizePayloadRules()
	return cfg
}
func TestPayloadReplaceRoles(t *testing.T) {
	for _, tc := range []struct {
		protocol, root, role, body string
		position                   int
	}{
		{"openai", "", "user", `{"messages":[{"role":"user","content":[{"type":"image","text":"old"}]},{"role":"assistant","content":"old"},{"role":"user","content":[{"type":"text","text":"NEW"},{"type":"tool_result","text":"old"},{"type":"text","thought":true,"text":"old"}]}]}`, 2},
		{"claude", "", "system", `{"system":[{"type":"text","text":"NEW"},{"type":"thinking","text":"old"}],"messages":[{"role":"system","content":"old"}]}`, 1},
		{"codex", "", "system", `{"instructions":"old","input":[{"type":"agent_message","role":"system","content":"old"},{"type":"message","role":"system","content":[{"type":"input_text","text":"NEW"}]}]}`, 2},
		{"responses", "", "user", `{"instructions":"old","input":"NEW"}`, 1},
		{"openai-response", "", "developer", `{"input":[{"type":"additional_tools","role":"developer","content":"old"},{"role":"developer","content":"NEW"}]}`, 1},
		{"gemini", "", "system", `{"system_instruction":{"parts":[{"text":"NEW"},{"text":"old","thought":true}]},"contents":[{"role":"model","parts":[{"text":"old"}]}]}`, 1},
		{"antigravity", "request", "user", `{"contents":[{"role":"user","parts":[{"text":"old"}]}],"request":{"contents":[{"role":"user","parts":[{"text":"NEW"},{"text":"old","functionResponse":{}}]}]}}`, 1},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			cfg := replacementFixture(config.PayloadReplaceTarget{Role: tc.role, Positions: []int{tc.position, tc.position, 9}}, config.PayloadReplacement{"old": "mid"}, config.PayloadReplacement{"pattern": "(?i)(MID)", "replacement": "$1!"}, config.PayloadReplacement{"mid!": "NEW"})
			raw := []byte(strings.ReplaceAll(tc.body, "NEW", "old"))
			before := bytes.Clone(raw)
			for _, from := range []string{"claude", "", "openai-response", "RESPONSES"} {
				got := ApplyPayloadConfigWithRequest(cfg, "native", tc.protocol, from, tc.root, raw, raw, "alias(high)", "", nil)
				want := tc.body
				if from == "" || from == "claude" {
					want = string(before)
				}
				if string(got) != want || !bytes.Equal(raw, before) {
					t.Errorf("from=%s got %s", from, got)
				}
			}
		})
	}
}

func TestPayloadReplacePathSelections(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		paths      []string
	}{
		{"query", `{"tools":[{"type":"function","description":"NEW"},{"type":"custom","description":"old"},{"type":"function","description":"NEW"}]}`, []string{`tools.#(type=="function")#.description`, "tools.0.description"}},
		{"nested", `{"input":[{"type":"additional_tools","tools":[{"name":"a","description":"NEW"},{"name":"b","description":"old"}]}]}`, []string{`input.#(type=="additional_tools")#.tools.#(name=="a")#.description`}},
		{"logical", `{"tools":[{"type":"function","description":"old"},{"type":"custom","description":"NEW"},{"type":"function","name":"a","description":"NEW"}]}`, []string{`tools.#(type=="function" && name=="a" || type=="custom")#.description`}},
		{"projection", `{"groups":[{"meta":[{"v":"NEW"},{"v":1}]},{"meta":[{"v":"NEW"}]}]}`, []string{`groups.#.meta.#.v`}},
		{"first", `{"groups":[{"id":"x"},{"id":"x","v":"old"}]}`, []string{`groups.#(id=="x").v`}},
		{"escaped path", `{"x.y":{"a*b":"NEW","other":"old"},"empty":[],"x":3}`, []string{`x\.y.a\*b`, "x", "empty", "missing"}},
		{"computed", `{"text":"old","nested":{"text":"old"}}`, []string{"text|@this", "@pretty.text", "nested", "@this", "!\"old\""}},
		{"wildcard", `{"first":1,"fields":[{"d":"NEW"}],"final":[{"d":"old"}]}`, []string{"f*.#.d", "fields.0.d"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The second replacement detects nodes visited twice.
			cfg := replacementFixture(config.PayloadReplaceTarget{Paths: tc.paths}, config.PayloadReplacement{"NEW": "duplicate"}, config.PayloadReplacement{"old": "NEW"})
			raw := []byte(strings.ReplaceAll(tc.body, "NEW", "old"))
			out := ApplyPayloadConfigWithRoot(cfg, "alias", "custom", "", raw, nil, "", "responses")
			if string(out) != tc.body {
				t.Fatalf("got %s", out)
			}
		})
	}
}

func TestPayloadReplaceOrderAndObserver(t *testing.T) {
	models := []config.PayloadModelRule{{Name: "*", Protocol: "openai", FromProtocol: "responses"}}
	cfg := replacementFixture(config.PayloadReplaceTarget{Paths: []string{"reasoning_effort", "remove", "source"}}, config.PayloadReplacement{"low": "high"})
	cfg.Payload.Override = []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning_effort": "low", "remove": "low"}}}
	cfg.Payload.Filter = []config.PayloadFilterRule{{Models: models, Params: []string{"remove"}}}
	raw := []byte(`{"source":"low","remove":"intact","other":9007199254740993}`)
	out, authority := ApplyPayloadConfigWithThinkingAuthority(cfg, "alias", "openai", "", raw, nil, "", "responses")
	if !authority.Effort || authority.Summary || gjson.GetBytes(out, "reasoning_effort").Str != "high" || gjson.GetBytes(out, "remove").Exists() || gjson.GetBytes(out, "other").Raw != "9007199254740993" {
		t.Fatal(string(out), authority)
	}
	if got := ApplyPayloadConfigWithRoot(cfg, "alias", "openai", "", raw, nil, "", "claude"); !bytes.Equal(raw, got) {
		t.Fatal(string(got))
	}
	cfg.Payload.Override = nil
	out, authority = ApplyPayloadConfigWithThinkingAuthority(cfg, "alias", "openai", "", []byte(`{"reasoning_effort":"low"}`), nil, "", "responses")
	if !authority.Effort || authority.Summary {
		t.Fatal(string(out), authority)
	}
}

func BenchmarkPayloadReplaceLarge(b *testing.B) {
	raw := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("x", 1<<20) + `"}]}`)
	for _, mode := range []string{"disabled", "literal", "regex"} {
		cfg := &config.Config{}
		if mode != "disabled" {
			step := config.PayloadReplacement{"absent": ""}
			if mode == "regex" {
				step = config.PayloadReplacement{"pattern": "absent", "replacement": ""}
			}
			cfg = replacementFixture(config.PayloadReplaceTarget{Role: "user", All: true}, step)
		}
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			for b.Loop() {
				got := ApplyPayloadConfigWithRoot(cfg, "alias", "openai", "", raw, nil, "", "responses")
				if &got[0] != &raw[0] {
					b.Fatal("unchanged body copied")
				}
			}
		})
	}
}

func TestPayloadReplaceInteractionsInputShapes(t *testing.T) {
	for _, tc := range []struct {
		name, role, body string
		position         int
	}{
		{"plain", "user", `{"input":"NEW","system_instruction":"old"}`, 1},
		{"single content", "user", `{"input":{"type":"text","text":"NEW"}}`, 1},
		{"flat multimodal", "user", `{"input":[{"type":"image","data":"old"},{"type":"text","text":"NEW"},{"type":"text","text":"NEW"}]}`, 1},
		{"flat counts once", "user", `{"input":[{"type":"text","text":"old"},{"type":"text","text":"old"}]}`, 2},
		{"history", "user", `{"input":[{"type":"user_input","content":[{"type":"image","data":"old"}]},{"type":"model_output","content":[{"type":"text","text":"old"}]},{"type":"thought","content":[{"type":"text","text":"old"}]},{"type":"function_result","result":"old"},{"type":"function_call","arguments":{"text":"old"}},{"type":"user_input","content":[{"type":"text","text":"NEW"},{"type":"text","text":"old","thought":true},{"type":"audio","data":"old"}]},{"type":"user_input","content":"old"}]}`, 2},
		{"system", "system", `{"input":"old","system_instruction":"NEW","previous_interaction_id":"old"}`, 1},
		{"no developer", "developer", `{"input":"old","system_instruction":"old"}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := replacementFixture(config.PayloadReplaceTarget{Role: tc.role, Positions: []int{tc.position}}, config.PayloadReplacement{"old": "NEW"})
			raw := []byte(strings.ReplaceAll(tc.body, "NEW", "old"))
			got := ApplyPayloadConfigWithRoot(cfg, "alias", "interactions", "", raw, nil, "", "responses")
			if string(got) != tc.body {
				t.Fatalf("unexpected interaction: %s", got)
			}
		})
	}
}
