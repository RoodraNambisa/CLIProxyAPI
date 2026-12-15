package helps

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCodexUsageRequestEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, body   string
		top, update  usage.Effort
		source       usage.EffortSource
		renewal      bool
		legacy, mode string
	}{
		{"last effective", `{"reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"high"}},{"type":"configuration\u005fupdate","reasoning":{"effort":" disabled "}},{"type":"configuration_update","text":{"format":"plain"}},{"type":"configuration_update","reasoning":{"effort":null}},{"type":"configuration_update","reasoning":{"effort":false}},{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`, usage.EffortLow, usage.EffortDisabled, usage.SourceUpdate, true, "", "persistent"},
		{"public", `{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`, usage.EffortUnset, 0, usage.SourceTopLevel, true, "", "persistent"},
		{"activation only", `{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`, usage.EffortUnset, 0, usage.SourceTopLevel, false, "", "persistent"},
		{"renewal only", `{"input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`, 0, 0, 0, true, "", ""},
		{"escaped keys", `{"reaso\u006eing":{"eff\u006frt":"LOW"},"input":[{"type":"configuration_update","reasoning":{"effort":"ultra"}}]}`, usage.EffortLow, usage.EffortUltra, usage.SourceUpdate, false, "", "ultra"},
		{"unknown", `{"reasoning":{"effort":"Future_Level"}}`, usage.EffortUnknown, 0, usage.SourceTopLevel, false, "future_level", ""},
		{"noise", `{"thinking":{"effort":"disabled"},"output_config":{"effort":"disabled"},"reasoning":{"experimental":{"persistent":{"deadline":null}}},"input":[{"type":"function_call","arguments":{"type":"configuration_update","reasoning":{"effort":"disabled","experimental":{"persistent":{"deadline":"24h"}}}}},{"role":"user","content":"configuration_update","reasoning":{"effort":"disabled"}}]}`, 0, 0, 0, false, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(tc.body)
			r := NewUsageReporter(t.Context(), "codex", "fixture", nil)
			r.SetCodexClientRequest(core.Request{Payload: body}, core.Options{SourceFormat: translator.FormatOpenAIResponse}, usage.TransportSSE)
			r.SetCodexOutbound(body, "openai-response")
			if string(body) != tc.body {
				t.Fatal("usage changed request bytes")
			}
			clear(body)
			got := r.buildRecord(usage.Detail{}, false)
			want := usage.ExecutionInfo{ClientEffort: tc.top, ClientUpdate: tc.update, OutboundEffort: tc.top, OutboundUpdate: tc.update, EffortSource: tc.source, RenewalRequested: tc.renewal}
			if got.Execution != want || got.UpstreamTransport != usage.TransportSSE || got.ReasoningEffort != tc.legacy || got.WorkMode != tc.mode {
				t.Fatalf("got %+v legacy=%q mode=%q, want %+v legacy=%q mode=%q", got.Execution, got.ReasoningEffort, got.WorkMode, want, tc.legacy, tc.mode)
			}
		})
	}
}

func TestCodexUsageRequestPolicyChanges(t *testing.T) {
	cfg := &config.Config{}
	cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"reasoning.effort": "medium"}}}
	for _, tc := range []struct {
		name, source, model, original, before, after string
		transform                                    usage.EffortTransform
	}{
		{"same tier only", "openai-response", "m", `{"reasoning":{"effort":"low"}}`, `{"reasoning":{"effort":"low"}}`, `{"reasoning":{"effort":"low"},"service_tier":"auto"}`, 0},
		{"activation only", "openai-response", "m", `{"reasoning":{"effort":"medium"}}`, `{"reasoning":{"effort":"medium"}}`, `{"reasoning":{"effort":"medium","experimental":{"persistent":{"deadline":"24h"}}}}`, usage.TransformPayload},
		{"payload last", "openai-response", "m(high)", `{"reasoning":{"effort":"low"}}`, `{"reasoning":{"effort":"high"}}`, `{"reasoning":{"effort":"medium"}}`, usage.TransformPayload},
		{"removed", "openai-response", "m", `{"reasoning":{"effort":"low"}}`, `{}`, `{}`, usage.TransformRemoved},
		{"normalized", "openai-response", "m(rev)", `{"reasoning":{"effort":"minimal"}}`, `{"reasoning":{"effort":"low"}}`, `{"reasoning":{"effort":"low"}}`, usage.TransformNormalized},
		{"unexplained", "openai-response", "m", `{}`, `{"reasoning":{"effort":"medium"}}`, `{"reasoning":{"effort":"medium"}}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewUsageReporter(t.Context(), "codex", "fixture", nil)
			r.SetCodexClientRequest(core.Request{Payload: []byte(tc.original)}, core.Options{SourceFormat: translator.FromString(tc.source)}, usage.TransportHTTP)
			r.ObserveCodexThinking(tc.model, []byte(tc.original), []byte(tc.before))
			r.ObserveCodexPayload(cfg, []byte(tc.before), []byte(tc.after))
			r.SetCodexOutbound([]byte(tc.after), tc.source)
			if r.execution.Transform != tc.transform {
				t.Fatalf("got %+v, want %s", r.execution, tc.transform)
			}
		})
	}
}

func TestCodexUsageTurnsBranchDeadlineAndEviction(t *testing.T) {
	var turns CodexUsageTurns
	const update = `{"reasoning":{"effort":"medium"},"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`
	parent := &UsageReporter{provider: "codex", responseExecution: usage.ExecutionInfo{DeadlineAt: 100, DeadlineReason: usage.DeadlineActivated}}
	parent.SetTranslatedReasoningEffort([]byte(update), "codex")
	turns.Remember(parent, []byte(`{"response":{"id":"root"}}`))
	child := &UsageReporter{provider: "codex"}
	child.SetTranslatedReasoningEffort([]byte(`{"reasoning":{"effort":"low"}}`), "codex")
	turns.Inherit(child, []byte(`{"previous_response_id":"root"}`))
	if child.execution.EffortSource != usage.SourcePreviousResponse || child.execution.OutboundUpdate != 0 || child.execution.OutboundEffort != usage.EffortLow || child.effort != "disabled" || child.execution.DeadlineReason != usage.DeadlineInherited || child.execution.DeadlineAt != 100 {
		t.Fatalf("lost baseline, inherited update or deadline: %+v", child.execution)
	}
	child.responseExecution = usage.ExecutionInfo{DeadlineAt: 200, DeadlineReason: usage.DeadlineUpdated}
	turns.Remember(child, []byte(`{"response":{"id":"child"}}`))
	for id, expected := range map[string]int64{"root": 100, "child": 200, "other": 0} {
		next := &UsageReporter{}
		turns.Inherit(next, []byte(fmt.Sprintf(`{"previous_response_id":%q}`, id)))
		if next.execution.DeadlineAt != expected || next.effortUpdate != (expected != 0) {
			t.Fatalf("branch %s: %+v", id, next.execution)
		}
	}
	explicit := &UsageReporter{}
	explicit.SetTranslatedReasoningEffort([]byte(`{"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]}`), "codex")
	turns.Inherit(explicit, []byte(`{"previous_response_id":"root"}`))
	if explicit.execution.DeadlineAt != 0 || explicit.execution.EffortSource != usage.SourceUpdate || explicit.effort != "high" {
		t.Fatalf("explicit update lost: %+v", explicit.execution)
	}
	turns.Remember(explicit, []byte(`{"response":{"id":"child"}}`))
	if turns.links["child"].deadline != 0 {
		t.Fatal("reused id retained an old deadline")
	}
	for i := range maxUsageTurns {
		turns.Remember(parent, []byte(fmt.Sprintf(`{"response":{"id":"r%d"}}`, i)))
	}
	if len(turns.links) != maxUsageTurns || turns.links["root"].deadline != 0 {
		t.Fatal("deadlines escaped the update eviction boundary")
	}
	turns = CodexUsageTurns{}
	next := &UsageReporter{}
	turns.Inherit(next, []byte(`{"previous_response_id":"r1"}`))
	if next.execution != (usage.ExecutionInfo{}) || next.effort != "" {
		t.Fatal("inherited across connections")
	}
}

func TestCodexUsageRequestClientSources(t *testing.T) {
	for _, tc := range []struct {
		format translator.Format
		body   string
		want   usage.Effort
	}{
		{translator.FormatOpenAI, `{"reasoning_effort":"high","reasoning":{"effort":"disabled"}}`, usage.EffortHigh},
		{translator.FormatClaude, `{"thinking":{"type":"disabled"},"output_config":{"effort":"high"}}`, usage.EffortNone},
		{translator.FormatClaude, `{"thinking":{"type":"adaptive"},"output_config":{"effort":"max"}}`, usage.EffortMax},
		{translator.FormatGemini, `{"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}}}`, usage.EffortHigh},
		{translator.FormatGemini, `{"generation_config":{"thinking_config":{"thinking_budget":0}}}`, usage.EffortNone},
		{translator.FormatGemini, `{"generationConfig":{"thinking_level":"LOW"}}`, usage.EffortLow},
	} {
		r := &UsageReporter{provider: "codex"}
		r.SetCodexClientRequest(core.Request{Payload: []byte(`{"reasoning":{"effort":"medium"}}`)}, core.Options{SourceFormat: tc.format, OriginalRequest: []byte(tc.body)}, usage.TransportWebSocket)
		if r.execution.ClientEffort != tc.want || r.execution.ClientUpdate != 0 {
			t.Fatalf("original %s got %+v, want %s", tc.body, r.execution, tc.want)
		}
	}
	const replay = `{"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}],"reasoning":{"effort":"low"}}`
	for _, tc := range []struct {
		original string
		update   usage.Effort
	}{
		{`{"reasoning":{"effort":"medium"},"input":[]}`, usage.EffortHigh},
		{`{"reasoning":{"effort":"medium"},"input":[{"type":"configuration_update","reasoning":{"effort":"none"}}]}`, usage.EffortNone},
	} {
		r := &UsageReporter{provider: "codex"}
		r.SetCodexClientRequest(core.Request{Payload: []byte(replay)}, core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: []byte(tc.original)}, usage.TransportWebSocket)
		if r.execution.ClientEffort != usage.EffortMedium || r.execution.ClientUpdate != tc.update {
			t.Fatalf("original %s replay lost priority: %+v", tc.original, r.execution)
		}
	}
}

func TestCodexUsageRequestSkipsUnrelatedContent(t *testing.T) {
	const before = `{"input":[{"type":"configuration_update","reasoning":{"effort":"high"}},`
	for _, tail := range []string{
		`{"type":"configuration_update","reasoning":{"effort":"` + strings.Repeat("a", 128<<10) + `"}}`,
		`{"type":"configuration_update","reasoning":{"effort":{"effort":"disabled"}}}`,
		`{"type":"configuration_update","reasoning":{"effort":"a\nb"}}`,
		`{"type":"function_call","arguments":{"type":"configuration_update","reasoning":{"effort":"disabled"}}}`,
		`{"role":"user","content":"` + strings.Repeat(`\u0061`, 64<<10) + `"}`,
		`null`,
	} {
		settings := codexUsageEfforts([]byte(before + tail + `]}`))
		if settings.update != "high" || settings.renewal || settings.top != "" {
			t.Fatalf("non-effort item changed settings: %+v", settings)
		}
	}
}

func TestCodexUsageRequestSteer(t *testing.T) {
	var turns CodexUsageTurns
	idle := &UsageReporter{provider: "codex"}
	idle.SetCodexOutbound([]byte(`{"reasoning":{"effort":"low"}}`), "codex")
	control := []byte(`{"type":"response.steer","input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}],"service_tier":"priority"}`)
	idle.SetCodexSteer(CodexSteerReasoning(control))
	if idle.execution.ClientUpdate != usage.EffortDisabled || idle.execution.OutboundUpdate != usage.EffortDisabled || idle.execution.OutboundEffort != 0 || idle.upstreamTransport != usage.TransportWebSocket {
		t.Fatalf("idle steer captured routing body: %+v", idle.execution)
	}
	turns.Remember(idle, []byte(`{"response":{"id":"r1"}}`))
	active := &UsageReporter{provider: "codex"}
	active.SetCodexSteerSuccessor(control, core.SteerReasoning{})
	turns.InheritFrom(active, "r1")
	if active.execution.EffortSource != usage.SourcePreviousResponse || active.execution.ClientUpdate != 0 || active.execution.OutboundUpdate != 0 || active.effectiveServiceTier != "priority" || active.upstreamTransport != usage.TransportWebSocket {
		t.Fatalf("active steer reused a submitted frame: %+v", active.execution)
	}
}

func TestCodexUsageRequestReadErrors(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx    context.Context
		err    error
		status usage.ResponseStatus
	}{
		{t.Context(), io.ErrUnexpectedEOF, usage.StatusDisconnected},
		{t.Context(), &websocket.CloseError{Code: websocket.CloseAbnormalClosure}, usage.StatusDisconnected},
		{t.Context(), &websocket.CloseError{Code: websocket.CloseMessageTooBig}, 0},
		{t.Context(), errors.New("invalid frame"), 0},
		{cancelled, io.EOF, 0},
	} {
		r := &UsageReporter{}
		r.ObserveCodexReadError(tc.ctx, tc.err)
		if got := r.buildRecord(usage.Detail{}, true).Execution.Status; got != tc.status {
			t.Fatalf("read error %v got %s, want %s", tc.err, got, tc.status)
		}
	}
}

func TestCodexUsageTurnsDeadlineSnapshot(t *testing.T) {
	r := &UsageReporter{provider: "codex"}
	r.SetTranslatedReasoningEffort([]byte(`{"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`), "codex")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 50 {
			r.ObserveCodexResponse([]byte(`{"type":"response.output_item.done","item":{"type":"reasoning_deadline","reason":"activated","deadline":"2030-01-01T00:00:00Z"}}`), "response.output_item.done")
		}
	}()
	var turns CodexUsageTurns
	event := []byte(`{"response":{"id":"parent"}}`)
	for range 50 {
		turns.Remember(r, event)
	}
	<-done
	turns.Remember(r, event)
	if turns.links["parent"].deadline != 1893456000 {
		t.Fatal("lost response deadline")
	}
}

func BenchmarkCodexUsageRequest(b *testing.B) {
	history := strings.Repeat("s", 256<<10)
	for name, template := range map[string]string{
		"absent": `{"input":[{"role":"user","content":"%s"}]}`,
		"top":    `{"input":[{"role":"user","content":"%s"}],"reasoning":{"effort":"high"}}`,
		"update": `{"input":[{"role":"user","content":"%s"},{"type":"configuration_update","reasoning":{"effort":"disabled"}}],"reasoning":{"effort":"medium"}}`,
	} {
		b.Run(name, func(b *testing.B) {
			body := []byte(fmt.Sprintf(template, history))
			req := core.Request{Payload: body}
			opts := core.Options{OriginalRequest: body, SourceFormat: translator.FormatOpenAIResponse}
			outbound := bytes.Clone(body)
			b.SetBytes(int64(len(body) + len(outbound)))
			b.ReportAllocs()
			for b.Loop() {
				var reporter UsageReporter
				reporter.provider = "codex"
				reporter.SetCodexClientRequest(req, opts, usage.TransportSSE)
				reporter.SetCodexOutbound(outbound, "openai-response")
			}
		})
	}
}

func TestCodexUsageRequestLargeUpdateAndContinuation(t *testing.T) {
	// Quoted delimiters and a nested fake update must not hide the real,
	// escaped update or turn a tool result into a user turn.
	input := `{"type":"function_call_output","output":"` + strings.Repeat(`]: [\"role\":\"user\"`, 16000) + `"}`
	document := func(extra string) codexEfforts {
		return readCodexEfforts([]byte(`{"previous_response_id":"resp_test","input":[`+input+extra+`],"tools":[{"type":"clock"}]}`), true)
	}
	clean := document("")
	if clean.fresh || clean.update != "" || clean.renewal || clean.parent == (deadlineHash{}) {
		t.Fatalf("tool result was interpreted as a control: %+v", clean)
	}
	renewed := document(`,{"type":"configur\u0061tion_update","r\u0065asoning":{"effort":"high","experimental":{"persistent":{"deadline":"24h"}}}}`)
	if !renewed.renewal || renewed.update != "high" || !renewed.clock || renewed.fresh {
		t.Fatalf("missed renewal: %+v", renewed)
	}
	if next := document(`,{"role":"u\u0073er","content":"next"}`); !next.fresh {
		t.Fatal("an escaped user role must break inheritance")
	}
}
