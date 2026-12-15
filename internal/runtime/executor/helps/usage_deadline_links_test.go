package helps

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func linkedReporter(transport usage.Transport) *UsageReporter {
	r := &UsageReporter{
		provider: "codex", authID: "fixture", authIndex: "slot", model: "model",
		apiKey: "client", upstreamTransport: transport, requestedAt: time.Unix(deadlineStamp-60, 0),
	}
	r.correlation.SessionID = "session"
	return r
}

func deadlineEvent(id, fields string) string {
	return fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"status":"completed"%s}}`, id, fields)
}

const linkedCutoff = `,"output":[` + activatedItem + `]`
const linkedRequest = `{"previous_response_id":"root","input":[]}`

// Call the same observers in wire order, including publication before WS history is updated.
func linkedExchange(t *testing.T, cache *ResponseDeadlines, turns *CodexUsageTurns, body string, frames ...string) usage.Record {
	t.Helper()
	r := linkedReporter(usage.TransportSSE)
	if turns != nil {
		r.upstreamTransport = usage.TransportWebSocket
	}
	request := []byte(body)
	r.SetCodexOutbound(request, "openai-response")
	if turns != nil {
		turns.Inherit(r, request)
	} else {
		q, err := http.NewRequest(http.MethodPost, "https://fixture.invalid/responses", nil)
		if err != nil {
			t.Fatal(err)
		}
		r.BindResponseDeadlines(q, cache)
	}
	clear(request)
	for _, frame := range frames {
		raw := []byte(frame)
		if turns != nil {
			r.ObserveCodexResponse(raw, "")
		} else {
			r.ObserveResponsesEvent(OpenAIStreamEvent{Data: raw}, nil)
		}
		clear(raw)
	}
	record := r.buildRecord(usage.Detail{}, false)
	if turns != nil {
		last := []byte(frames[len(frames)-1])
		turns.Remember(r, last)
		clear(last)
	}
	return record
}

func TestUsageDeadlineResponseChains(t *testing.T) {
	for _, mode := range []string{"ws", "sse"} {
		for _, tc := range []struct {
			name, early, terminal string
		}{
			{"contradictory parent", "", `,"previous_response_id":"other"`},
			{"null parent", "", `,"previous_response_id":null`},
			{"contradictory creation", `{"type":"response.created","response":{"id":"child","status":"in_progress","previous_response_id":"other"}}`, ""},
			{"null creation", `{"type":"response.created","response":{"id":"child","previous_response_id":null}}`, `,"previous_response_id":"root"`},
			{"contradictory progress", `{"type":"response.in_progress","response":{"id":"child","previous_response_id":"other"}}`, ""},
			{"different terminal", `{"type":"response.created","response":{"id":"foreign"}}`, ""},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				var cache ResponseDeadlines
				var turns *CodexUsageTurns
				if mode == "ws" {
					turns = &CodexUsageTurns{}
				}
				linkedExchange(t, &cache, turns, persistentPublic, deadlineEvent("root", linkedCutoff))
				child := linkedExchange(t, &cache, turns, linkedRequest, tc.early, deadlineEvent("child", tc.terminal))
				next := linkedExchange(t, &cache, turns, `{"previous_response_id":"child","input":[]}`, deadlineEvent("next", ""))
				if child.Execution.DeadlineAt != 0 || next.Execution.DeadlineAt != 0 || child.PreviousEffort != 0 {
					t.Errorf("unrelated response inherited: child=%+v next=%+v previous=%s", child.Execution, next.Execution, child.PreviousEffort)
				}
				sibling := linkedExchange(t, &cache, turns, linkedRequest, deadlineEvent("sibling", ""))
				if sibling.Execution.DeadlineReason != usage.DeadlineInherited {
					t.Errorf("lost unaffected sibling: %+v", sibling.Execution)
				}
			})
		}
	}
}

func TestUsageDeadlineEventIdentity(t *testing.T) {
	const created = `{"type":"response.created","response":{"id":"root"}}`
	const foreign = `{"type":"response.output_item.done","response_id":"other","item":` + activatedItem + `}`
	const valid = `{"type":"response.output_item.added","response_id":"ro\u006ft","item":` + activatedItem + `}`
	for _, mode := range []string{"ws", "sse"} {
		for _, tc := range []struct {
			name   string
			before []string
			want   bool
		}{
			{"foreign", []string{created, foreign}, false},
			{"foreign before terminal", []string{foreign}, false},
			{"different terminal", []string{`{"type":"response.created","response":{"id":"other","reasoning":{"effort":"disabled"}}}`, foreign}, false},
			{"same", []string{created, valid}, true},
			{"delayed identity", []string{valid}, true},
			{"foreign after valid", []string{created, valid, foreign}, true},
			{"anonymous", []string{`{"type":"response.output_item.done","item":` + activatedItem + `}`}, true},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				var cache ResponseDeadlines
				var turns *CodexUsageTurns
				if mode == "ws" {
					turns = &CodexUsageTurns{}
				}
				r := linkedExchange(t, &cache, turns, persistentPublic, append(tc.before, deadlineEvent("root", ""))...)
				next := linkedExchange(t, &cache, turns, linkedRequest, deadlineEvent("next", ""))
				if (r.Execution.DeadlineAt == deadlineStamp) != tc.want || r.Execution.ResponsePersistent != tc.want ||
					r.Persistent.Response != 0 || (next.Execution.DeadlineReason == usage.DeadlineInherited) != tc.want {
					t.Errorf("current=%+v response=%s next=%+v", r.Execution, r.Persistent.Response, next.Execution)
				}
			})
		}
	}
}

func TestUsageDeadlineDuplicateResponse(t *testing.T) {
	for _, mode := range []string{"ws", "sse"} {
		for _, tc := range []struct{ name, body string }{
			{"self", linkedRequest}, {"reissued", persistentPublic}, {"ordinary", `{}`}, {"another parent", `{"previous_response_id":"branch","input":[]}`},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				var cache ResponseDeadlines
				var turns *CodexUsageTurns
				if mode == "ws" {
					turns = &CodexUsageTurns{}
				}
				linkedExchange(t, &cache, turns, persistentPublic, deadlineEvent("root", linkedCutoff))
				linkedExchange(t, &cache, turns, persistentPublic, deadlineEvent("branch", linkedCutoff))
				duplicate := linkedExchange(t, &cache, turns, tc.body, deadlineEvent("root", ""))
				again := linkedExchange(t, &cache, turns, linkedRequest, deadlineEvent("child", ""))
				if duplicate.Execution.DeadlineAt != 0 || again.Execution.DeadlineAt != 0 || again.PreviousEffort != 0 {
					t.Errorf("reused response: duplicate=%+v next=%+v previous=%s", duplicate.Execution, again.Execution, again.PreviousEffort)
				}
			})
		}
	}
}

func TestUsageDeadlineTerminalReplay(t *testing.T) {
	for _, mode := range []string{"sse", "ws"} {
		for _, tc := range []struct {
			first string
			want  usage.ResponseStatus
		}{
			{`{"type":"response.failed","response":{"id":"root"}}`, usage.StatusFailed},
			{`{"type":"response.cancelled","response":{"id":"root"}}`, usage.StatusCancelled},
			{`{"type":"response.incomplete","response":{"id":"root","incomplete_details":{"reason":"max_output_tokens"}}}`, usage.StatusIncomplete},
		} {
			t.Run(mode+"/"+tc.want.String(), func(t *testing.T) {
				var cache ResponseDeadlines
				var turns *CodexUsageTurns
				if mode == "ws" {
					turns = &CodexUsageTurns{}
				}
				root := linkedExchange(t, &cache, turns, persistentPublic, tc.first, deadlineEvent("root", linkedCutoff))
				child := linkedExchange(t, &cache, turns, linkedRequest, deadlineEvent("child", ""))
				if root.Execution.Status != tc.want || root.Execution.DeadlineAt != 0 || child.Execution.DeadlineAt != 0 {
					t.Errorf("status=%s deadline=%d inherited=%d", root.Execution.Status, root.Execution.DeadlineAt, child.Execution.DeadlineAt)
				}
			})
		}
	}
}

func TestUsageDeadlineItemReplay(t *testing.T) {
	const older = `{"type":"response.output_item.done","sequence_number":3,"response_id":"child","item":{"type":"reasoning_deadline","reason":"updated","deadline":"2030-01-02T00:00:00Z"}}`
	const newer = `{"type":"response.output_item.done","sequence_number":5,"response_id":"child","item":` + activatedItem + `}`
	const created = `{"type":"response.created","response":{"id":"child"}}`
	for name, frames := range map[string][]string{
		"replayed item":   {created, older, newer, older},
		"before identity": {newer, older},
		"after terminal":  {deadlineEvent("child", linkedCutoff), older},
	} {
		t.Run(name, func(t *testing.T) {
			var cache ResponseDeadlines
			child := linkedExchange(t, &cache, nil, persistentPublic, append(frames, deadlineEvent("child", ""))...)
			next := linkedExchange(t, &cache, nil, `{"previous_response_id":"child"}`, deadlineEvent("next", ""))
			if child.Execution.DeadlineAt != deadlineStamp || next.Execution.DeadlineAt != deadlineStamp {
				t.Fatalf("current=%s/%d next=%d", child.Execution.DeadlineReason, child.Execution.DeadlineAt, next.Execution.DeadlineAt)
			}
		})
	}
}

func TestUsageDeadlineWSReplay(t *testing.T) {
	var turns CodexUsageTurns
	root := linkedReporter(usage.TransportWebSocket)
	root.SetCodexOutbound([]byte(persistentChange), "codex")
	event := []byte(deadlineEvent("root", linkedCutoff))
	root.ObserveCodexResponse(event, "")
	turns.Remember(root, event)
	turns.Remember(root, []byte(deadlineEvent("other", "")))
	if _, ok := turns.links["other"]; ok {
		t.Error("terminal reused for an unrelated response")
	}
	child := linkedReporter(usage.TransportWebSocket)
	turns.Inherit(child, []byte(linkedRequest))
	turns.InheritFrom(child, "root")
	child.ObserveCodexResponse([]byte(deadlineEvent("child", `,"previous_response_id":null`)), "")
	if rec := child.buildRecord(usage.Detail{}, false); rec.WorkMode != "" || rec.Execution.DeadlineAt != 0 {
		t.Errorf("contradicted inheritance survived replay: mode=%q deadline=%d", rec.WorkMode, rec.Execution.DeadlineAt)
	}
	linkedExchange(t, nil, &turns, persistentPublic, deadlineEvent("root", ""))
	turns.Remember(root, event)
	next := linkedExchange(t, nil, &turns, linkedRequest, deadlineEvent("next", ""))
	if next.Execution.DeadlineAt != 0 || next.PreviousEffort != 0 {
		t.Errorf("duplicate parent restored: deadline=%d previous=%s", next.Execution.DeadlineAt, next.PreviousEffort)
	}
	other := linkedReporter(usage.TransportWebSocket)
	other.authID = "new"
	turns.Remember(other, []byte(deadlineEvent("new", "")))
	turns.Remember(root, event)
	if turns.scope != other.turnScope() {
		t.Error("replayed terminal replaced the new account's history")
	}
}

func TestUsageDeadlineWSUnverifiedTerminal(t *testing.T) {
	for _, last := range []string{
		`{"type":"response.completed","response":{"status":"completed"}}`,
		`{"type":"response.failed","response":{"id":"child"}}`,
		`{"type":"response.cancelled","response":{"id":"child"}}`,
		`{"type":"response.done","response":{"id":"child","status":503}}`,
		`{"type":"response.incomplete","response":{"id":"child","status":"failed","incomplete_details":{"reason":"steered"}}}`,
	} {
		var turns CodexUsageTurns
		linkedExchange(t, nil, &turns, persistentChange, deadlineEvent("root", linkedCutoff))
		child := linkedExchange(t, nil, &turns, linkedRequest, `{"type":"response.created","response":{"id":"child"}}`, last)
		next := linkedExchange(t, nil, &turns, `{"previous_response_id":"child"}`, deadlineEvent("next", ""))
		if child.Execution.DeadlineReason == usage.DeadlineInherited || next.Execution.DeadlineAt != 0 {
			t.Errorf("current=%d inherited=%d for %s", child.Execution.DeadlineAt, next.Execution.DeadlineAt, last)
		}
	}
}

func TestUsageDeadlineHTTPAccount(t *testing.T) {
	header := func(account string) func(*UsageReporter, *http.Request) {
		return func(_ *UsageReporter, req *http.Request) {
			req.Header["ChatGPT-Account-ID"] = []string{account}
		}
	}
	var cache ResponseDeadlines
	persistentHTTP(t, &cache, "root", "", "", linkedCutoff, header("a"))
	for _, account := range []string{"a", "b"} {
		child := persistentHTTP(t, &cache, account, "root", "", "", header(account))
		if (child.Execution.DeadlineReason == usage.DeadlineInherited) != (account == "a") {
			t.Errorf("account %s: deadline=%d", account, child.Execution.DeadlineAt)
		}
	}
}

func TestUsageDeadlineHTTPParentAtDispatch(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		before, duplicate, missingID bool
	}{
		{"parent completed later", false, false, false},
		{"parent invalidated before settlement", true, true, false},
		{"missing terminal ID", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cache ResponseDeadlines
			root := func() {
				linkedExchange(t, &cache, nil, persistentPublic, deadlineEvent("root", linkedCutoff))
			}
			if tc.before {
				root()
			}
			r := linkedReporter(usage.TransportSSE)
			r.SetCodexOutbound([]byte(linkedRequest), "openai-response")
			q, err := http.NewRequest(http.MethodPost, "https://fixture.invalid/responses", nil)
			if err != nil {
				t.Fatal(err)
			}
			r.BindResponseDeadlines(q, &cache)
			if !tc.before || tc.duplicate {
				root()
			}
			r.ObserveCodexResponse([]byte(`{"type":"response.created","response":{"id":"child"}}`), "")
			terminal := deadlineEvent("child", "")
			if tc.missingID {
				terminal = `{"type":"response.completed","response":{"status":"completed"}}`
			}
			r.ObserveCodexResponse([]byte(terminal), "")
			current := r.buildRecord(usage.Detail{}, false)
			next := linkedExchange(t, &cache, nil, `{"previous_response_id":"child","input":[]}`, deadlineEvent("next", ""))
			if current.Execution.DeadlineAt != 0 || next.Execution.DeadlineAt != 0 {
				t.Errorf("invalid parent at dispatch/settlement: current=%+v next=%+v", current.Execution, next.Execution)
			}
		})
	}
}

func TestUsageDeadlineDuplicateWithoutInitialCutoff(t *testing.T) {
	for name, first := range map[string]string{"persistent": persistentPublic, "ordinary": `{}`} {
		t.Run(name, func(t *testing.T) {
			var cache ResponseDeadlines
			linkedExchange(t, &cache, nil, first, deadlineEvent("root", ""))
			linkedExchange(t, &cache, nil, persistentPublic, deadlineEvent("root", linkedCutoff))
			if next := linkedExchange(t, &cache, nil, linkedRequest, deadlineEvent("child", "")); next.Execution.DeadlineAt != 0 {
				t.Fatal(next.Execution)
			}
		})
	}
}

func TestUsageDeadlineReusedIncomplete(t *testing.T) {
	for _, mode := range []string{"sse", "ws"} {
		var cache ResponseDeadlines
		var turns *CodexUsageTurns
		if mode == "ws" {
			turns = &CodexUsageTurns{}
		}
		linkedExchange(t, &cache, turns, persistentPublic, deadlineEvent("root", linkedCutoff))
		linkedExchange(t, &cache, turns, linkedRequest, `{"type":"response.incomplete","response":{"id":"root","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`)
		next := linkedExchange(t, &cache, turns, linkedRequest, deadlineEvent("next", ""))
		if next.Execution.DeadlineAt != 0 {
			t.Errorf("%s %+v", mode, next.Execution)
		}
	}
}

func TestUsageDeadlineHTTPRecycledParent(t *testing.T) {
	var cache ResponseDeadlines
	linkedExchange(t, &cache, nil, persistentPublic, deadlineEvent("root", linkedCutoff))
	r := linkedReporter(usage.TransportHTTP)
	r.SetCodexOutbound([]byte(linkedRequest), "openai-response")
	req, err := http.NewRequest(http.MethodPost, "https://fixture.invalid/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.BindResponseDeadlines(req, &cache)
	for i := range maxResponseDeadlines {
		l := responseDeadlineLink{cache: &cache, scope: r.link.scope, id: deadlineID(fmt.Sprintf("filler%d", i))}
		l.settle(&usage.ExecutionInfo{Status: usage.StatusCompleted, DeadlineAt: deadlineStamp}, r.requestedAt)
	}
	linkedExchange(t, &cache, nil, persistentPublic, deadlineEvent("root", linkedCutoff))
	r.ObserveResponsesJSON([]byte(`{"id":"child","status":"completed"}`))
	if rec := r.buildRecord(usage.Detail{}, false); rec.Execution.DeadlineAt != 0 {
		t.Fatal(rec.Execution)
	}
}

func TestUsageDeadlineConcurrentWSSnapshot(t *testing.T) {
	var turns CodexUsageTurns
	linkedExchange(t, nil, &turns, persistentChange, deadlineEvent("root", linkedCutoff))
	r := linkedReporter(usage.TransportWebSocket)
	turns.Inherit(r, []byte(linkedRequest))
	var wg sync.WaitGroup
	event := []byte(deadlineEvent("child", `,"previous_response_id":null`))
	wg.Go(func() { r.ObserveCodexResponse(event, "") })
	_ = r.buildRecordForModel("auxiliary", usage.Detail{}, false)
	wg.Wait()
	if rec := r.buildRecord(usage.Detail{}, false); rec.WorkMode != "" || rec.Execution.DeadlineAt != 0 {
		t.Fatal(rec.Execution)
	}
}

func TestUsageDeadlineEventOrder(t *testing.T) {
	r := linkedReporter(usage.TransportSSE)
	r.ObserveCodexResponse([]byte(`{"type":"response.output_item.added","response_id":"root","item":`+activatedItem+`}`), "")
	r.ObserveCodexResponse([]byte(`{"type":"response.output_item.done","item":{"type":"reasoning_deadline","reason":"updated","deadline":"2030-01-02T00:00:00Z"}}`), "")
	r.ObserveCodexResponse([]byte(deadlineEvent("root", "")), "")
	if rec := r.buildRecord(usage.Detail{}, false); rec.Execution.DeadlineReason != usage.DeadlineUpdated || rec.Execution.DeadlineAt != deadlineStamp+86400 {
		t.Fatal(rec.Execution)
	}
}

func TestUsageDeadlineWSSteered(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprint(late), func(t *testing.T) {
			var turns CodexUsageTurns
			linkedExchange(t, nil, &turns, persistentChange, `{"type":"response.incomplete","response":{"id":"root","status":"incomplete","incomplete_details":{"reason":"steered"}`+linkedCutoff+`}}`)
			r := linkedReporter(usage.TransportWebSocket)
			created := []byte(`{"type":"response.created","response":{"id":"child","previous_response_id":"root"}}`)
			if late {
				r.ObserveCodexResponse(created, "")
			}
			r.SetCodexSteer(CodexSteerReasoning([]byte(`{"type":"response.steer","input":"keep going","previous_response_id":"root"}`)))
			turns.InheritFrom(r, "root")
			if !late {
				r.ObserveCodexResponse(created, "")
			}
			r.ObserveCodexResponse([]byte(deadlineEvent("child", "")), "")
			rec := r.buildRecord(usage.Detail{}, false)
			if rec.WorkMode != "persistent" || rec.Execution.DeadlineAt != deadlineStamp || rec.Execution.DeadlineReason != usage.DeadlineInherited || rec.Execution.EffortSource != usage.SourcePreviousResponse {
				t.Fatal(rec.Execution)
			}
		})
	}
}

func TestUsageDeadlineWSBoundaries(t *testing.T) {
	var turns CodexUsageTurns
	linkedExchange(t, nil, &turns, persistentChange, deadlineEvent("root", linkedCutoff))
	for name, mutate := range map[string]func(*UsageReporter){
		"auth":    func(r *UsageReporter) { r.authID = "new" },
		"slot":    func(r *UsageReporter) { r.authIndex = "new" },
		"client":  func(r *UsageReporter) { r.apiKey = "new" },
		"session": func(r *UsageReporter) { r.correlation.SessionID = "new" },
		"model":   func(r *UsageReporter) { r.model = "new" },
		"expired": func(r *UsageReporter) { r.requestedAt = time.Unix(deadlineStamp, 0) },
	} {
		r := linkedReporter(usage.TransportWebSocket)
		mutate(r)
		turns.Inherit(r, []byte(linkedRequest))
		if r.execution.DeadlineAt != 0 || r.execution.EffortSource == usage.SourcePreviousResponse || name != "expired" && r.previousEffort != 0 {
			t.Errorf("%s: %+v", name, r.execution)
		}
	}
	r := linkedReporter(usage.TransportWebSocket)
	r.SetCodexOutbound([]byte(linkedRequest), "codex")
	turns.Inherit(r, []byte(linkedRequest))
	r.ObserveCodexResponse([]byte(deadlineEvent("child", `,"previous_response_id":null`)), "")
	if rec := r.buildRecord(usage.Detail{}, false); rec.WorkMode != "" || rec.PreviousEffort != 0 || rec.Execution.EffortSource != 0 || rec.Execution.DeadlineAt != 0 {
		t.Errorf("disproved parent still applied: %+v", rec.Execution)
	}
}

func TestUsageDeadlineInputScope(t *testing.T) {
	for _, mode := range []string{"ws", "sse"} {
		for _, tc := range []struct {
			name, body string
			inherit    bool
		}{
			{"tool text", `{"input":[{"type":"function_call_output","output":"user"}],"previous_response_id":"root"}`, true},
			{"tool object", `{"input":[{"type":"function_call_output","output":{"role":"user"}}],"previous_response_id":"root"}`, true},
			{"escaped user", `{"previous_response_id":"root","input":[{"type":"message","r\u006fle":"us\u0065r"}]}`, false},
			{"user after renewal", `{"previous_response_id":"root","input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}},{"role":"user","content":"new"}]}`, false},
			{"user after mode update", `{"previous_response_id":"root","reasoning":{"effort":"high"},"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}},{"role":"user","content":"new"}]}`, false},
			{"tool after mode update", `{"previous_response_id":"root","reasoning":{"effort":"high"},"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}},{"type":"function_call_output","output":"ok"}]}`, true},
			{"new string", `{"input":"continue","previous_response_id":"root"}`, false},
			{"scalar item", `{"input":["continue"],"previous_response_id":"root"}`, false},
			{"large escaped role", `{"input":[{"type":"function_call_output","output":"` + strings.Repeat("x", 1<<17) + `"},{"role":"\u0075ser"}],"previous_response_id":"root"}`, false},
			{"large quoted bracket", `{"input":[{"type":"function_call_output","output":"` + strings.Repeat("x", 1<<17) + `],\"previous_response_id\":\"root\""}],"previous_response_id":"other"}`, false},
			{"large nested array", `{"input":[{"type":"function_call_output","output":[{"role":"user","content":"` + strings.Repeat("x", 1<<17) + `"}]}],"previous_response_id":"root"}`, true},
			{"large escaped parent", `{"input":[{"type":"function_call_output","output":"` + strings.Repeat("x", 1<<17) + `"}],"previous_response_\u0069d":"root"}`, true},
			{"escaped parent", `{"input":[],"previous_\u0072esponse_id":"r\u006fot"}`, true},
			{"repeated parent", `{"input":[],"previous_response_id":"root","previous_response_id":"other"}`, false},
			{"different parent", `{"input":[],"previous_response_id":" root "}`, false},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				var cache ResponseDeadlines
				var turns *CodexUsageTurns
				if mode == "ws" {
					turns = &CodexUsageTurns{}
				}
				linkedExchange(t, &cache, turns, persistentPublic, deadlineEvent("root", linkedCutoff))
				child := linkedExchange(t, &cache, turns, tc.body, deadlineEvent("child", ""))
				if (child.Execution.DeadlineReason == usage.DeadlineInherited) != tc.inherit {
					t.Fatal(child.Execution)
				}
			})
		}
	}
}

func TestUsageDeadlineAmbiguousEnvelope(t *testing.T) {
	for _, terminal := range []string{
		`{"type":"response.completed","response_id":"other","response":{"id":"root"` + linkedCutoff + `}}`,
		`{"type":"response.completed","response":{"id":"other","id":"root"` + linkedCutoff + `}}`,
	} {
		var cache ResponseDeadlines
		r := linkedExchange(t, &cache, nil, persistentPublic, terminal)
		next := linkedExchange(t, &cache, nil, linkedRequest, deadlineEvent("child", ""))
		if r.Execution.DeadlineAt != 0 || next.Execution.DeadlineAt != 0 || r.Execution.Status != usage.StatusCompleted {
			t.Errorf("ambiguous envelope: %+v next=%+v", r.Execution, next.Execution)
		}
	}
}

func TestUsageDeadlineLateSteerMismatch(t *testing.T) {
	var turns CodexUsageTurns
	linkedExchange(t, nil, &turns, persistentChange, deadlineEvent("root", linkedCutoff))
	r := linkedReporter(usage.TransportWebSocket)
	r.ObserveCodexResponse([]byte(`{"type":"response.created","response":{"id":"child","previous_response_id":"different"}}`), "")
	r.SetCodexSteer(CodexSteerReasoning([]byte(`{"type":"response.steer","previous_response_id":"root","input":"steer"}`)))
	turns.InheritFrom(r, "root")
	r.ObserveCodexResponse([]byte(deadlineEvent("child", "")), "")
	if rec := r.buildRecord(usage.Detail{}, false); rec.WorkMode != "" || rec.Execution.DeadlineAt != 0 || rec.PreviousEffort != 0 {
		t.Fatal(rec.Execution)
	}
}

func BenchmarkUsageDeadlineParent(b *testing.B) {
	for _, tc := range []struct{ name, body string }{
		{"escaped", `{"input":[{"type":"function_call_output","output":"` + strings.Repeat(`{\"k\":\"text\",\"n\":42}`, 40000) + `"}],"previous_response_id":"prev","reasoning":{"effort":"disabled"}}`},
		{"many", `{"input":[` + strings.Repeat(`{"type":"function_call_output","call_id":"call","output":"`+strings.Repeat("a", 68)+`"},`, 8192) + `{"role":"developer","content":"X"}],"previous_response_id":"prev"}`},
	} {
		raw := []byte(tc.body)
		b.Run(tc.name+"/settings", func(b *testing.B) {
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				_ = codexUsageEfforts(raw)
			}
		})
		b.Run(tc.name+"/outbound", func(b *testing.B) {
			r := linkedReporter(usage.TransportSSE)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				r.SetTranslatedReasoningEffort(raw, "codex")
			}
		})
		b.Run(tc.name+"/websocket", func(b *testing.B) {
			r := linkedReporter(usage.TransportWebSocket)
			turns := CodexUsageTurns{scope: r.turnScope(), links: map[string]codexUsageTurn{"prev": {deadline: deadlineStamp}}}
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				r.execution = usage.ExecutionInfo{}
				r.SetTranslatedReasoningEffort(raw, "codex")
				turns.Inherit(r, raw)
			}
			if r.execution.DeadlineReason != usage.DeadlineInherited {
				b.Fatal("missed eligible parent")
			}
		})
	}
}

func TestUsageDeadlineSurvivesOrdinaryTraffic(t *testing.T) {
	var cache ResponseDeadlines
	linkedExchange(t, &cache, nil, persistentPublic, deadlineEvent("root", linkedCutoff))
	for i := range maxResponseDeadlines + 10 {
		linkedExchange(t, &cache, nil, `{}`, deadlineEvent(fmt.Sprintf("other-%d", i), ""))
	}
	next := linkedExchange(t, &cache, nil, linkedRequest, deadlineEvent("next", ""))
	if len(cache.ordinary) != maxResponseDeadlines || len(cache.ordinaryOrder) != maxResponseDeadlines {
		t.Fatal("unbounded ordinary response cache")
	}
	if next.Execution.DeadlineReason != usage.DeadlineInherited {
		t.Fatalf("ordinary traffic evicted active cutoff: %+v", next.Execution)
	}
}
