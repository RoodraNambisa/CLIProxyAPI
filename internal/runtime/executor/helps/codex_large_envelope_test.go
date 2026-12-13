package helps

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func TestLargeEnvelopeReusesOnlyUntouchedPayloads(t *testing.T) {
	input := `[{"role":"user","content":"` + strings.Repeat("history ", 4096) + `"}]`
	body := []byte(`{"model":"test","stream":true,"instructions":"hello","input":` + input + `}`)
	original := bytes.Clone(body)
	opts := CodexRequestRewriteOptions{Model: "test", Stream: CodexStreamForceEnabled, StripResponseState: true, EnsureInstructions: true}
	if allocations := testing.AllocsPerRun(10, func() {
		out, err := RewriteCodexRequestEnvelope(body, opts)
		if err != nil || &out[0] != &body[0] {
			t.Fatal("unnecessary full body copy")
		}
	}); allocations != 0 {
		t.Errorf("unchanged envelope allocated %.1f objects", allocations)
	}
	for _, pad := range []string{" ", "\n", "\r\n\t "} {
		raw := []byte(pad + string(body) + pad)
		out, err := RewriteCodexRequestEnvelope(raw, opts)
		if err != nil || !bytes.Equal(out, body) || &out[0] != &raw[len(pad)] {
			t.Fatalf("invalid whitespace boundary %q: %v", pad, err)
		}
		if err = visitCodexTopLevelFields(out, func([]byte, []byte) {}); err != nil {
			t.Fatalf("downstream key scan: %v", err)
		}
	}
	for _, tail := range []string{
		`"model":"other"`, `"\u006dodel":"again"`, `"stream":false`,
		`"stre\u0061m":null`, `"previous_response_id":"prev"`,
		`"gen\u0065rate":false`, `"stream_options":{"include_usage":true}`,
		`"instructions":null`, `"prompt_cache_retention":"24h"`,
	} {
		raw := []byte(string(body[:len(body)-1]) + "," + tail + "}")
		copied := bytes.Clone(raw)
		out, err := RewriteCodexRequestEnvelope(raw, opts)
		if err != nil || !bytes.Equal(raw, copied) || !gjson.ValidBytes(out) || gjson.GetBytes(out, "input").Raw != input ||
			gjson.GetBytes(out, "model").String() != "test" || !gjson.GetBytes(out, "stream").Bool() || bytes.Equal(out, raw) {
			t.Fatalf("late field %q was not handled: %v", tail, err)
		}
	}
	if !bytes.Equal(body, original) {
		t.Fatal("caller buffer modified")
	}
}

func TestLargeUsageAndServiceTierControls(t *testing.T) {
	prefix := `{"input":[{"type":"message","content":"` + strings.Repeat("test ", 5000) + `"}],`
	cfg := &config.Config{}
	for _, field := range []string{`"service_tier"`, `"servic\u0065_tier"`} {
		body := []byte(prefix + field + `:"priority","reasoning":{"effort":"high"}}`)
		saved := bytes.Clone(body)
		reporter := &UsageReporter{provider: "codex"}
		reporter.SetRequestServiceTierFromPayload(body)
		if reporter.effectiveServiceTier != "priority" || reporter.effort != "high" {
			t.Fatalf("usage %q / %q", reporter.effectiveServiceTier, reporter.effort)
		}
		out := ApplyCodexPayloadConfig(cfg, false, "model", "codex", body, body, "model")
		if !bytes.Equal(body, saved) || gjson.GetBytes(out, "service_tier").Exists() || !gjson.GetBytes(out, "input").IsArray() {
			t.Fatalf("tier filter %s", field)
		}
	}
}

func BenchmarkCodexEnvelopeAtScale(b *testing.B) {
	for _, size := range []int{4 << 10, 1 << 20, 16 << 20} {
		payload := []byte(`{"model":"example","stream":true,"instructions":"","input":[{"type":"message","content":"` + strings.Repeat("x", size) + `"}],"tools":[]}`)
		b.Run(fmt.Sprintf("%d-KiB", size>>10), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			opts := CodexRequestRewriteOptions{Model: "example", Stream: CodexStreamForceEnabled, StripResponseState: true, EnsureInstructions: true}
			for b.Loop() {
				out, err := RewriteCodexRequestEnvelope(payload, opts)
				if err != nil || HasCodexToolDeclarations(out) {
					b.Fatal("invalid envelope")
				}
			}
		})
	}
}

func TestLargeToolAndEffortHistoryControls(t *testing.T) {
	prefix := `{"tools":[],"input":[{"role":"user","content":"` + strings.Repeat("history ", 4096) + `"},`
	for _, item := range []string{`{"type":"additional_tools","tools":[{}]}`, `{"type":"additional_\u0074ools","tools":[{}]}`} {
		if !HasCodexToolDeclarations([]byte(prefix + item + `]}`)) {
			t.Fatalf("missed tools in %q", item)
		}
	}
	item := `{"type":"configuration_upda\u0074e","reasoning":{"effort":"high"}}`
	if got, changed := translatedUsageEffort([]byte(prefix+item+`]}`), "codex"); got != "high" || !changed {
		t.Fatalf("update: %s / %v", got, changed)
	}
}

func TestLargeLateControlsAndLogRedaction(t *testing.T) {
	for _, pad := range []string{strings.Repeat("a", 64<<10), strings.Repeat("str_ing:", 4096)} {
		start := `{"input":"` + pad + `",`
		for _, tail := range []string{
			`"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":false,"thread_id":"demo","cpa_session_instructions":"start"},"prompt_cache_key":"fixture-cache"`,
			`"client_met\u0061data":{"ws_request_header_x_openai_internal_codex_responses_lite":false,"thread_id":"demo","cpa_session_\u0069nstructions":"start"},"prompt_cach\u0065_key":"fixture-cache"`,
		} {
			body := []byte(start + tail + "}")
			headers := http.Header{CodexResponsesLiteHeader: {"true"}}
			if s := SnapshotCodexResponsesLite(body, headers, false); !s.Specified || s.Enabled {
				t.Fatal("explicit frame flag did not take precedence")
			}
			SyncCodexFrameHeaders(headers, body, true, nil)
			if got := codexRoutingHeader(headers, "Thread-Id"); got != "demo" {
				t.Fatalf("thread header = %q", got)
			}
			if err := (&CodexInstructionTurn{}).CheckFinal(body); err == nil {
				t.Fatal("reserved marker went undetected")
			}
			for _, packet := range [][]byte{body, body[:len(body)-1]} {
				if !SnapshotCodexPromptCacheLog(t.Context(), packet).ProtectsKey("fixture-cache") {
					t.Fatal("missing log policy")
				}
			}
		}
		if s := SnapshotCodexResponsesLite([]byte(start+`"other":1}`), http.Header{CodexResponsesLiteHeader: {"true"}}, false); !s.Enabled {
			t.Fatal("header not applied")
		}
	}
}
