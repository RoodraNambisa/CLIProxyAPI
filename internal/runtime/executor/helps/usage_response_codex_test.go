package helps

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func TestObserveCodexResponseEvidence(t *testing.T) {
	const item = `{"type":"reasoning_deadline","reason":"activated","deadline":"2026-12-15T11:12:13.456+09:00"}`
	activation := usage.ExecutionInfo{
		ResponsePersistent: true, DeadlineReason: usage.DeadlineActivated,
		DeadlineAt: time.Date(2026, 12, 15, 2, 12, 13, 0, time.UTC).Unix(),
	}
	terminal := activation
	terminal.Status = usage.StatusCompleted
	for _, tc := range []struct {
		name, event, frame string
		want               usage.ExecutionInfo
	}{
		{"created", "", `{"type":"response.created","response":{"reasoning":{"effort":"high"},"status":"in_progress"}}`, usage.ExecutionInfo{ResponseEffort: usage.EffortHigh}},
		{"in_progress", "response.in_progress", `{"response":{"reasoning":{"effort":"xhigh","experimental":{"persistent":{"deadline":"24h"}}}}}`, usage.ExecutionInfo{ResponseEffort: usage.EffortXHigh, ResponsePersistent: true}},
		{"no_event", "", `{"response":{"reasoning":{"effort":"none"}}}`, usage.ExecutionInfo{ResponseEffort: usage.EffortNone}},
		{"disabled", "json", `{"reasoning":{"effort":"disabled"}}`, usage.ExecutionInfo{ResponseEffort: usage.EffortDisabled}},
		{"persistent_effort", "", `{"type":"response.created","response":{"reasoning":{"effort":"persistent"}}}`, usage.ExecutionInfo{ResponseEffort: usage.EffortPersistent}},
		{"json", "json", `{"status":"completed","reasoning":{"experimental":{"persistent":{"deadline":"24h"}},"effort":"ultra"}}`, usage.ExecutionInfo{Status: usage.StatusCompleted, ResponseEffort: usage.EffortUltra, ResponsePersistent: true}},
		{"escaped", "", ` {"ty\u0070e":"response.cr\u0065ated","r\u0065sponse":{"reason\u0069ng":{"eff\u006frt":"h\u0069gh","experimental":{"persistent":{"deadline":"2\u0034h"}}}}} `, usage.ExecutionInfo{ResponseEffort: usage.EffortHigh, ResponsePersistent: true}},
		{"item_added", "response.output_item.added", `{"item":` + item + `}`, activation},
		{"item_done", "", `{"item":` + item + `,"type":"response.output_item.done"}`, activation},
		{"terminal", "", `{"type":"response.completed","response":{"output":[null,{"type":"message"},` + item + `]}}`, terminal},
		{"late_type", "", `{"response":{"output":[true, [{"type":"reasoning_deadline"}], ` + item + `, 0 ], "status":"completed"}, "type":"response.done"}`, terminal},
		{"json_output", "json", `{"output":[` + item + `],"status":"completed"}`, terminal},
		{"deadline_exceeded", "", `{"type":"response.incomplete","response":{"incomplete_details":{"reason":"reasoning_deadline_exceeded"}}}`, usage.ExecutionInfo{Status: usage.StatusIncomplete, IncompleteReason: usage.IncompleteDeadline, ResponsePersistent: true}},
		{"status_wins", "response.completed", `{"response":{"incomplete_details":{"reason":"max_output_tokens"},"status":"incomplete"}}`, usage.ExecutionInfo{Status: usage.StatusIncomplete, IncompleteReason: usage.IncompleteTokens}},
		{"token_alias", "response.done", `{"response":{"status":"incomplete","incomplete_details":{"reason":"max_tokens"}}}`, usage.ExecutionInfo{Status: usage.StatusIncomplete, IncompleteReason: usage.IncompleteTokens}},
		{"filter", "json", `{"status":"incomplete","incomplete_details":{"reason":"content_filter"}}`, usage.ExecutionInfo{Status: usage.StatusIncomplete, IncompleteReason: usage.IncompleteFilter}},
		{"unknown", "json", `{"reasoning":{"effort":"future"},"status":"incomplete","incomplete_details":{"reason":"future"}}`, usage.ExecutionInfo{ResponseEffort: usage.EffortUnknown, Status: usage.StatusIncomplete, IncompleteReason: usage.IncompleteOther}},
		{"steered_with_error", "response.incomplete", `{"response":{"incomplete_details":{"reason":"steered"},"error":{"message":"fixture"}}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"cancelled_with_reason", "response.cancelled", `{"response":{"incomplete_details":{"reason":"interrupted"}}}`, usage.ExecutionInfo{Status: usage.StatusCancelled}},
		{"bare_http_error", "json", `{"status":400,"error":{"type":"reasoning_deadline_exceeded"},"reasoning":{"effort":false,"experimental":{"persistent":{"deadline":true}}}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"error_in_done", "", `{"type":"response.done","response":{"error":{"code":"test"},"status":"completed"}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"bare_error", "json", `{"error":{"message":"test"}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"explicit_failure", "response.failed", `{"response":{"status":"completed"}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"status_conflict", "response.completed", `{"status":503,"response":{"status":"completed","error":null}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"nested_status", "response.done", `{"body":{"status_code":502},"response":{"status":"completed"}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"error_event", "response.error", `{"response":{"status":"completed"}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"null_error", "response.done", `{"status":200,"error":null,"response":{"error":null,"status":"completed"}}`, usage.ExecutionInfo{Status: usage.StatusCompleted}},
		{"done", "", `{"type":"response.done","response":{}}`, usage.ExecutionInfo{Status: usage.StatusCompleted}},
		{"failed", "", `{"type":"response.done","response":{"status":"failed"}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"failed_event", "", `{"type":"response.failed"}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"error", "", `{"type":"error","error":{"message":"synthetic"}}`, usage.ExecutionInfo{Status: usage.StatusFailed}},
		{"cancelled", "", `{"type":"response.cancelled"}`, usage.ExecutionInfo{Status: usage.StatusCancelled}},
		{"canceled", "", `{"type":"response.done","response":{"status":"canceled"}}`, usage.ExecutionInfo{Status: usage.StatusCancelled}},
		{"disconnect", "json", `{"status":"disconnected"}`, usage.ExecutionInfo{Status: usage.StatusDisconnected}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &UsageReporter{provider: "codex"}
			r.ObserveCodexResponse([]byte(tc.frame), tc.event)
			if got := r.responseExecution; got != tc.want || r.observed {
				t.Fatalf("execution = %+v, want %+v, observed usage = %v", got, tc.want, r.observed)
			}
		})
	}
}

func TestObserveCodexResponseIncompleteReasons(t *testing.T) {
	for _, tc := range []struct {
		label string
		want  usage.IncompleteReason
	}{
		{"steered", usage.IncompleteSteered},
		{"interrupted", usage.IncompleteInterrupted},
		{"max_messages", usage.IncompleteMaxMessages},
		{"steered-private-payload", usage.IncompleteOther},
	} {
		response := `{"id":"fixture","status":"incomplete","incomplete_details":{"reason":"` + tc.label + `"}}`
		for _, wire := range []struct {
			transport    usage.Transport
			event, frame string
		}{
			{usage.TransportWebSocket, "response.incomplete", `{"type":"response.incomplete","response":` + response + `}`},
			{usage.TransportSSE, "", `{"type":"response.done","response":` + response + `}`},
			{usage.TransportHTTP, "json", response},
		} {
			t.Run(wire.transport.String()+"/"+tc.label, func(t *testing.T) {
				r := &UsageReporter{provider: "codex", upstreamTransport: wire.transport}
				r.ObserveCodexResponse([]byte(wire.frame), wire.event)
				got := r.buildRecord(usage.Detail{}, false)
				want := usage.ExecutionInfo{Status: usage.StatusIncomplete, IncompleteReason: tc.want}
				if got.Execution != want || r.steered != (tc.label == "steered") || r.observed {
					t.Fatalf("execution=%+v steered=%t observed usage=%t", got.Execution, r.steered, r.observed)
				}
			})
		}
	}
}

func TestObserveCodexResponseScope(t *testing.T) {
	const item = `{"type":"reasoning_deadline","reason":"updated","deadline":"2026-12-31T00:00:00Z"}`
	for _, tc := range []struct{ event, frame string }{
		{"", `{"type":"response.output_text.delta","delta":"reasoning_deadline_exceeded","response":{"status":"completed","reasoning":{"effort":"high"}}}`},
		{"response.function_call_arguments.delta", `{"delta":"{\"type\":\"reasoning_deadline\"}","item":` + item + `}`},
		{"", `{"response":{"effort":"persistent","reasoning":{"experimental":{"persistent":{"deadline":"48h"}}},"metadata":{"reasoning":{"effort":"high"}}}}`},
		{"", `{"type":"response.created","response":{"output":[` + item + `],"incomplete_details":{"reason":"reasoning_deadline_exceeded"}}}`},
		{"", `{"type":"response.content_part.done","item":` + item + `}`},
		{"", `{"type":"response.output_item.done","item":{"type":"function_call","arguments":` + item + `}}`},
		{"response.output_item.added", `{"item":{"type":"reasoning_deadline","reason":"inherited","deadline":"2026-12-31T00:00:00Z"}}`},
		{"response.output_item.done", `{"item":{"type":"reasoning_deadline","reason":"activated","deadline":"24h"}}`},
		{"response.output_item.done", `{"item":{"type":"reasoning_deadline","reason":"updated","deadline":1798000000}}`},
		{"response.output_item.done", `{"item":{"type":"reasoning_deadline","reason":"turn_start","deadline":"2026-12-31"}}`},
		{"json", `{"output":[{"type":"message","content":[` + item + `]},{"type":"function_call","arguments":{"response":{"reasoning":{"effort":"high"}}}}],"metadata":` + item + `}`},
		{"json", `{"status":"in_progress","output":[` + item + `]}`},
		{"json", `{"status":"future","incomplete_details":{"reason":"reasoning_deadline_exceeded"}}`},
		{"json", `{"response":{"status":"incomplete","reasoning":{"effort":"high"}}}`},
		{"", `{"status":"completed","reasoning":{"effort":"high"},"output":[` + item + `]}`},
		{"", `{"type":"other","response":{"status":"incomplete","reasoning":{"effort":"high"}}}`},
		{"response.completed", `{"type":"response.completed","response":{"model":"bad","status":"completed","output":[` + item + `]}} trailing`},
		{"", `{"type":"response.completed","response":{"status":"incomplete"}`},
		{"response.done", `{"response":{"model":"invalid","output":[1,]}}`},
		{"response.completed", `[{"response":{"model":"invalid"}}]`},
		{"", `[DONE]`},
	} {
		r := &UsageReporter{}
		r.ObserveCodexResponse([]byte(tc.frame), tc.event)
		if r.responseExecution != (usage.ExecutionInfo{}) || r.observed {
			t.Errorf("accepted unrelated or malformed evidence in %s: %+v", tc.frame, r.responseExecution)
		}
	}
}

func TestObserveCodexResponseBoundedLabels(t *testing.T) {
	label := strings.Repeat(`\u0061`, 8192)
	frame := []byte(`{"reasoning":{"effort":"` + label + `"},"status":"incomplete","incomplete_details":{"reason":"` + label + `"}}`)
	r := &UsageReporter{}
	if n := testing.AllocsPerRun(10, func() { r.ObserveCodexResponse(frame, "json") }); n != 0 {
		t.Fatalf("oversized escaped labels allocated %v times", n)
	}
	want := usage.ExecutionInfo{ResponseEffort: usage.EffortUnknown, Status: usage.StatusIncomplete, IncompleteReason: usage.IncompleteOther}
	if r.responseExecution != want {
		t.Fatalf("unbounded label handling: %+v", r.responseExecution)
	}
	r.ObserveCodexResponse([]byte(`{"type":"response.incomplete"}`), "")
	if r.responseExecution != want {
		t.Fatal("absent fields erased previous evidence")
	}
	r.ObserveCodexResponse([]byte(`{"type":"response.done","response":{"status":"completed"}}`), "")
	if got := r.responseExecution; got.Status != usage.StatusCompleted || got.IncompleteReason != usage.IncompleteUnset {
		t.Fatalf("stale incomplete reason after an explicit status change: %+v", got)
	}
}

func TestObserveCodexResponseTruncatedFrames(t *testing.T) {
	frame := []byte(`{"type":"response.completed","response":{"model":"served","service_tier":"priority","reasoning":{"effort":"high"},"output":[{"type":"function_call","arguments":"{\"key\":\"test\"}"},{"type":"reasoning_deadline","reason":"updated","deadline":"2026-12-31T00:00:00Z"}]}}`)
	r := &UsageReporter{}
	for i := range frame {
		r.ObserveCodexResponse(frame[:i], "")
		if r.observed || r.responseExecution != (usage.ExecutionInfo{}) {
			t.Fatalf("retained a partial frame at offset %d", i)
		}
	}
}

func TestObserveCodexResponseRetainsAndReplacesEvidence(t *testing.T) {
	var nilReporter *UsageReporter
	nilReporter.ObserveCodexResponse(nil, "")
	r := NewUsageReporter(t.Context(), "codex", "fixture", nil)
	r.execution = usage.ExecutionInfo{ClientEffort: usage.EffortLow, DeadlineAt: 100, DeadlineReason: usage.DeadlineInherited}
	r.Observe(usage.Detail{InputTokens: 3, OutputTokens: 5})
	r.ObserveCodexResponse([]byte(`{"type":"response.created","response":{"model":"early","service_tier":"auto","reasoning":{"effort":"low"}}}`), "")
	r.ObserveCodexResponse([]byte(`{"item":{"reason":"turn_start","deadline":"2026-12-14T12:00:00Z","type":"reasoning_deadline"}}`), "response.output_item.added")
	if got := r.responseExecution; got.DeadlineReason != usage.DeadlineTurnStart || got.ResponseEffort != usage.EffortLow {
		t.Fatalf("early evidence lost: %+v", got)
	}
	r.ObserveCodexResponse([]byte(`{"response":{"model":"final","reasoning":{"effort":"high"},"output":[{"type":"reasoning_deadline","reason":"activated","deadline":"2026-12-14T14:00:00Z"},{"deadline":"2026-12-14T13:00:00Z","type":"reasoning_deadline","reason":"updated"},{"type":"reasoning_deadline","reason":"updated","deadline":"invalid"}]}}`), "response.completed")
	r.ObserveCodexResponse([]byte(`{"response":{"service_tier":null,"reasoning":{"effort":""}}}`), "")
	r.ObserveCodexResponse(nil, "disconnected")
	got := r.buildRecord(r.observedDetail, false)
	want := usage.ExecutionInfo{
		ClientEffort: usage.EffortLow, ResponseEffort: usage.EffortHigh, Status: usage.StatusCompleted,
		ResponsePersistent: true, DeadlineReason: usage.DeadlineUpdated,
		DeadlineAt: time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC).Unix(),
	}
	if got.Execution != want || got.ResponseModel != "final" || got.ResponseServiceTier != "auto" || got.Detail.TotalTokens != 8 {
		t.Fatalf("unexpected record: %+v", got)
	}

	disconnected := &UsageReporter{}
	disconnected.ObserveCodexResponse(nil, "disconnected")
	if disconnected.responseExecution.Status != usage.StatusDisconnected {
		t.Fatal("missing confirmed disconnect")
	}
}

func TestObserveCodexResponseMetadataParity(t *testing.T) {
	for _, payload := range []string{
		`{"type":"response.created","response":{"model":" a ","service_tier":" priority "},"model":"shadow","service_tier":"shadow"}`,
		`{"type":"response.in_progress","model":"top","response":{"model":1,"service_tier":null,"usage":{"service_tier":"base"}}}`,
		`{"type":"response.completed","response":{"modelVersion":"alt","usage":{"service_tier":"base"}}}`,
		`{"type":"response.output_text.delta","model":"changed","response":{"service_tier":"flex"}}`,
		`{"type":"response.output_item.added","item":{"type":"message"},"response":{"model":"item-model","service_tier":"flex"}}`,
		`{"modelVersion":"top","message":{"model":"alt","usage":{"service_tier":"tier"}}}`,
		`{"interaction":{"model":"alt","service_tier":"tier"},"usage":{"service_tier":"backup"}}`,
		`{"response":{"m\u006fdel":"m\u006fdel","service_\u0074ier":"default"}}`,
		`{"response":{"model":"bad\nvalue","service_tier":"bad\u0000value"},"model":"clean","service_tier":"flex"}`,
		`{"response":{"model":"` + strings.Repeat("x", 513) + `","service_tier":"` + strings.Repeat("s", 129) + `"}}`,
		`{"response":{"model":"first","model":"last","service_tier":"first","service_tier":"last"}}`,
		`{"response":{"model":"bad","service_tier":"bad"}}x`,
	} {
		for _, event := range []string{"", "json"} {
			before, after := &UsageReporter{provider: "codex"}, &UsageReporter{provider: "codex"}
			frame := []byte(payload)
			before.ObserveResponseMetadata(frame)
			after.ObserveCodexResponse(frame, event)
			clear(frame)
			if before.observedDetail != after.observedDetail || before.observed != after.observed {
				t.Errorf("metadata mismatch %q %s: before %+v, after %+v", event, payload, before.observedDetail, after.observedDetail)
			}
		}
	}
}

func TestObserveCodexResponseLargeFrames(t *testing.T) {
	for _, position := range []string{"head", "tail", "missing", "no_metadata", "escaped"} {
		frame := codexUsageBenchmarkFrame(1<<20, position)
		if len(frame) != 1<<20 || !gjson.ValidBytes(frame) {
			t.Fatalf("invalid benchmark fixture %s", position)
		}
		r := &UsageReporter{}
		r.ObserveCodexResponse(frame, "")
		wantDeadline := position == "head" || position == "tail" || position == "escaped"
		if r.responseExecution.Status != usage.StatusCompleted || (r.responseExecution.DeadlineReason == usage.DeadlineUpdated) != wantDeadline || (r.responseExecution.ResponseEffort == usage.EffortHigh) != wantDeadline || r.observed != (position != "no_metadata") {
			t.Errorf("unexpected evidence for %s: %+v, observed = %v", position, r.responseExecution, r.observed)
		}
	}
}

func TestObserveCodexResponseDeltaSkipsLock(t *testing.T) {
	r := &UsageReporter{}
	frame := []byte(`{"type":"response.output_text.delta","delta":"text"}`)
	done := make(chan struct{})
	r.mu.Lock()
	go func() {
		defer close(done)
		r.ObserveCodexResponse(frame, "")
		r.ObserveCodexResponse(frame, "response.output_text.delta")
	}()
	select {
	case <-done:
		r.mu.Unlock()
	case <-time.After(2 * time.Second):
		r.mu.Unlock()
		<-done
		t.Fatal("ordinary delta tried to acquire reporter mutex")
	}
	if n := testing.AllocsPerRun(100, func() {
		r.ObserveCodexResponse(frame, "")
		r.ObserveCodexResponse(frame, "response.output_text.delta")
	}); n != 0 {
		t.Errorf("ordinary delta allocated %v times", n)
	}
}

func TestObserveCodexResponseConcurrentPublish(t *testing.T) {
	r := NewUsageReporter(t.Context(), "codex", "fixture", nil)
	low := []byte(`{"response":{"model":"low","reasoning":{"effort":"low"}}}`)
	high := []byte(`{"response":{"model":"high","reasoning":{"effort":"high"}}}`)
	r.ObserveCodexResponse(low, "response.created")
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, frame := range [][]byte{low, high} {
		wg.Go(func() {
			<-start
			for range 100 {
				r.ObserveCodexResponse(frame, "response.in_progress")
			}
		})
	}
	wg.Go(func() {
		<-start
		for range 100 {
			_ = r.buildRecord(usage.Detail{}, false)
		}
	})
	wg.Go(func() {
		<-start
		r.EnsurePublished(t.Context())
	})
	close(start)
	wg.Wait()
	detail, execution := r.observedDetail, r.responseExecution
	if !r.published || detail.ResponseModel != execution.ResponseEffort.String() {
		t.Fatalf("inconsistent snapshot: %+v %+v", detail, execution)
	}
	r.ObserveCodexResponse([]byte(`{"response":{"model":"late","reasoning":{"effort":"ultra"}}}`), "response.failed")
	r.ObserveCodexResponse(nil, "disconnected")
	if r.responseExecution != execution || r.observedDetail != detail {
		t.Fatal("published evidence changed")
	}
}
