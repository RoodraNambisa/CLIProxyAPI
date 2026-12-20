package helps

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestCodexPendingUsageIsolatedFields(t *testing.T) {
	var p CodexPendingUsage
	p.Observe("response.created", []byte(`{"response":{}}`))
	frame := []byte(`{"r\u0065sponse":{"id":"r\u0032","model":" first ","usage":{"total_tokens":57,"service_tier":"ignore"}}}`)
	p.Observe("response.queued", frame)
	clear(frame) // The reader can release or reuse the original bytes.
	p.Observe("response.in_progress", []byte(`{"response":{"id":"other","model":"wrong","service_tier":"wrong","reasoning":{"effort":"low"}}}`))
	p.Observe("response.in_progress", []byte(`{"response_id":"r2","response":{"service_tier":"pri\u006frity","reasoning":{"effort":"h\u0069gh","experimental":{"persistent":{"deadline":"24h"}}}}}`))

	r := &UsageReporter{}
	p.Confirm(r, []byte(`{"response":{"id":"r2"}}`))
	if !r.observed || r.observedDetail != (usage.Detail{ResponseModel: "first", ResponseServiceTier: "priority"}) ||
		r.responseExecution != (usage.ExecutionInfo{ResponseEffort: usage.EffortHigh}) || r.published || r.link != nil {
		t.Fatal("expected only the confirmed child's model, tier and effort")
	}
	if p.ShouldObserve("response.in_progress", []byte(`{"response_id":"other"}`)) || !p.ShouldObserve("response.in_progress", []byte(`{"response":{"id":"r2"}}`)) {
		t.Fatal("late response was attributed to the wrong child")
	}
	next := &UsageReporter{}
	p.Confirm(next, []byte(`{"response":{"id":"other"}}`))
	if next.observed || next.responseExecution != (usage.ExecutionInfo{}) {
		t.Fatal("unselected metadata survived into another successor")
	}
}

func TestCodexPendingUsageRejectsUntrustedFields(t *testing.T) {
	oversized := strings.Repeat("a", responseModelLimit+1)
	for _, frame := range []string{
		`{"response":{"model":"unowned"}}`,
		`{"response":{"id":"child","id":"child","model":"ambiguous"}}`,
		`{"previous_response_id":"old","response":{"previous_response_id":"wrong","id":"child","model":"ambiguous"}}`,
		`{"previous_response_id":"old","previous_response_id":"old","response":{"id":"child","model":"ambiguous"}}`,
		`{"response":{"previous_response_id":"old","previous_response_id":"old","id":"child","model":"ambiguous"}}`,
		`{"response_id":"parent","response":{"id":"child","model":"conflict"}}`,
		`{"response":{"id":"child","model":"broken"}`,
		`{"response":{"id":"child","model":"error","error":{"message":"ignored"}}}`,
		`{"response":{"id":"child","model":"bad\nname","service_tier":"bad\u0000tier"}}`,
		`{"response":{"id":"child","model":"` + oversized + `","service_tier":"` + strings.Repeat("b", responseTierLimit+1) + `"}}`,
		`{"response":{"id":"child","usage":{"total_tokens":93,"model":"ignore"},"output":[{"model":"tool","reasoning":{"effort":"high"}}]}}`,
	} {
		var p CodexPendingUsage
		p.Observe("response.created", []byte(`{"response":{}}`))
		p.Observe("response.in_progress", []byte(frame))
		r := &UsageReporter{}
		p.Confirm(r, []byte(`{"response":{"id":"child"}}`))
		if r.observed || r.responseExecution != (usage.ExecutionInfo{}) {
			t.Errorf("unexpected metadata from %.70s", frame)
		}
	}
}

func TestCodexPendingUsageMetadataParity(t *testing.T) {
	for _, tc := range []struct{ kind, frame string }{
		{"response.in_progress", `{"sequence_number":1,"response":{"id":"child","model":" served ","service_tier":"priority","reasoning":{"effort":"high"}},"model":"shadow","service_tier":"shadow"}`},
		{"response.in_progress", `{"previous_response_id":"parent","response":{"previous_response_id":"par\u0065nt","id":"child","model":"served"}}`},
		{"response.created", `{"response_id":"child","response":{"previous_response_id":"parent","model":"served","service_tier":"priority","reasoning":{"effort":"high"}}}`},
		{"response.queued", `{"sequence_number":4,"response_id":"child","model":"top","modelVersion":"shadow","service_tier":"flex","response":{"model":"bad\nname","service_tier":null}}`},
		{"response.in_progress", `{"response":{"id":"child","modelVersion":"nested","usage":{"total_tokens":93,"service_tier":"priority"},"output":[{"model":"tool","reasoning":{"effort":"high"}}]}}`},
		{"response.metadata", `{"response_id":"child","modelVersion":"version","response":{"modelVersion":"shadow"},"usage":{"service_tier":"base","total_tokens":91}}`},
		{"response.output_item.added", `{"response_id":"child","item":{"model":"tool"},"interaction":{"model":"interaction","service_tier":"flex"}}`},
		{"response.output_text.delta", `{"response_id":"child","sequence_number":1,"output_index":0,"message":{"model":"message","usage":{"service_tier":"default"}},"response":{"reasoning":{"effort":"high"}}}`},
		{"response.function_call_arguments.delta", `{"response_id":"child","m\u006fdel":"mo\u0064el","service_\u0074ier":"default","delta":"{\"model\":\"tool\"}"}`},
	} {
		frame := []byte(tc.frame)
		want := &UsageReporter{}
		want.ObserveCodexResponse(frame, tc.kind)
		var p CodexPendingUsage
		p.Observe("response.created", []byte(`{"response":{}}`))
		p.Observe(tc.kind, frame)
		clear(frame)
		got := &UsageReporter{}
		p.Confirm(got, []byte(`{"response":{"id":"child"}}`))
		if !want.observed || !got.observed || got.observedDetail != want.observedDetail || got.responseExecution != want.responseExecution {
			t.Errorf("%s: got %+v/%+v, want %+v/%+v", tc.kind, got.observedDetail, got.responseExecution, want.observedDetail, want.responseExecution)
		}
	}
}

func TestCodexPendingUsageFailureAndIdentity(t *testing.T) {
	const delta = "response.output_text.delta"
	var p CodexPendingUsage
	p.Observe("response.created", []byte(`{"response":{}}`))
	p.Observe("response.queued", []byte(`{"response_id":"child","modelVersion":"correct","sequence_number":1}`))
	p.Observe(delta, []byte(`{"response_id":"other","model":"other","service_tier":"other"}`))
	p.Observe(delta, []byte(`{"response_id":"child","service_tier":"priority","output_index":1}`))
	for _, frame := range []string{
		`{"response_id":"child","model":"wrong","error":{"message":"failed"}}`,
		`{"response_id":"child","model":"wrong","body":{"error":{"code":429}}}`,
		`{"response_id":"child","model":"wrong","status_code":503}`,
		`{"response_id":"child","model":"wrong","response":{"status":500}}`,
		`{"response_id":"child","model":"wrong","response":{"status":"failed"}}`,
		`{"response_id":"child","model":"wrong","response":{"id":"other"}}`,
		`{"response_id":"child","response_id":"other","model":"wrong"}`,
	} {
		p.Observe("response.in_progress", []byte(frame))
		p.Observe(delta, []byte(frame))
	}
	r := &UsageReporter{}
	p.Confirm(r, []byte(`{"response":{"id":"child"}}`))
	if r.observedDetail != (usage.Detail{ResponseModel: "correct", ResponseServiceTier: "priority"}) || r.responseExecution != (usage.ExecutionInfo{}) {
		t.Fatalf("foreign or failed event replaced metadata: %+v/%+v", r.observedDetail, r.responseExecution)
	}
	if p.ShouldObserve(delta, []byte(`{"response_id":"other","model":"stale"}`)) || !p.ShouldObserve(delta, []byte(`{"response_id":"child","model":"formal"}`)) {
		t.Fatal("metadata delta did not follow the confirmed response ID")
	}
}

func TestCodexPendingUsageOrdinaryDelta(t *testing.T) {
	const kind = "response.output_text.delta"
	frame := []byte(`{"type":"response.output_text.delta","response_id":"child","sequence_number":1,"delta":"plain text"}`)
	var p CodexPendingUsage
	p.Observe("response.created", []byte(`{"response":{}}`))
	if n := testing.AllocsPerRun(10, func() { p.Observe(kind, frame) }); n != 0 {
		t.Fatalf("ordinary pending delta allocated %v times", n)
	}
	r := &UsageReporter{}
	p.Confirm(r, []byte(`{"response":{"id":"child"}}`))
	if r.observed || p.ShouldObserve(kind, frame) {
		t.Fatal("ordinary delta reached metadata observation")
	}
	if !p.ShouldObserve("response.failed", []byte(`{"response":{"id":"child","error":{"message":"failed"}}}`)) {
		t.Fatal("metadata filter suppressed terminal failure")
	}
}

func TestCodexPendingUsageEffortProtocol(t *testing.T) {
	var p CodexPendingUsage
	p.Observe("response.created", []byte(`{"response":{}}`))
	p.Observe("response.in_progress", []byte(`{"response":{"id":"child","reasoning":{"effort":"disabled","experimental":{"persistent":{"deadline":"24h"}}},"output":[{"type":"reasoning_deadline","reason":"activated","deadline":"2030-01-01T00:00:00Z"}]}}`))
	r := &UsageReporter{provider: "codex", upstreamTransport: usage.TransportWebSocket}
	created := []byte(`{"type":"response.created","response":{"id":"child"}}`)
	p.Confirm(r, created)
	r.ObserveCodexResponse(created, "response.created")
	if r.responseProtocol != usage.PersistentCodex || r.responseExecution != (usage.ExecutionInfo{ResponseEffort: usage.EffortDisabled}) || r.observed {
		t.Fatalf("confirmed effort changed other evidence: protocol=%v execution=%+v", r.responseProtocol, r.responseExecution)
	}
	r.ObserveCodexResponse([]byte(`{"response":{"id":"child","reasoning":{"effort":"medium"}}}`), "response.completed")
	record := r.buildRecord(usage.Detail{}, false)
	if record.Persistent.Response != usage.PersistentUnset || record.Execution != (usage.ExecutionInfo{Status: usage.StatusCompleted, ResponseEffort: usage.EffortMedium}) {
		t.Fatalf("formal effort did not replace pending protocol: %+v %+v", record.Persistent, record.Execution)
	}
}

func TestCodexPendingUsageConfirmation(t *testing.T) {
	const metadata = `{"response":{"id":"child","model":"provisional","service_tier":"priority","reasoning":{"effort":"high"}}}`
	for _, confirm := range []string{
		`{"response":{}}`, `{"response_id":"child"}`, `{"response":{"id":"different"}}`,
		`{"response_id":"other","response":{"id":"child"}}`,
	} {
		var p CodexPendingUsage
		p.Observe("response.created", []byte(`{"response":{}}`))
		p.Observe("response.in_progress", []byte(metadata))
		r := &UsageReporter{}
		p.Confirm(r, []byte(confirm))
		if r.observed || r.responseExecution != (usage.ExecutionInfo{}) {
			t.Fatalf("accepted mismatched confirmation %s", confirm)
		}
	}
	var p CodexPendingUsage
	p.Observe("response.created", []byte(`{"response":{}}`))
	p.Observe("response.in_progress", []byte(metadata))
	r := &UsageReporter{published: true}
	p.Confirm(r, []byte(`{"response":{"id":"child"}}`))
	if r.observed || r.responseExecution != (usage.ExecutionInfo{}) {
		t.Fatal("updated an already published reporter")
	}
}
