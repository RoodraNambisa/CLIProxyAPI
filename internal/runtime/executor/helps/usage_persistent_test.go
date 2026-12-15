package helps

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

const (
	persistentNative  = `{"reasoning":{"effort":"disabled"}}`
	persistentPublic  = `{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"}]}`
	persistentChange  = `{"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`
	persistentRenewal = `{"input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`
	deadlineStamp     = int64(1893456000)
	activatedItem     = `{"type":"reasoning_deadline","reason":"activated","deadline":"2030-01-01T00:00:00Z"}`
)

func TestPersistentUsageProtocols(t *testing.T) {
	for _, tc := range []struct {
		name, provider, body, out, reply string
		status                           int
		want                             usage.PersistentInfo
	}{
		{"native sent", "codex", persistentNative, persistentNative, `{"status":"completed"}`, 200, usage.PersistentInfo{Client: usage.PersistentCodex, Outbound: usage.PersistentCodex, Sent: true}},
		{"native echo", "codex", persistentNative, persistentNative, persistentNative, 200, usage.PersistentInfo{Client: usage.PersistentCodex, Outbound: usage.PersistentCodex, Response: usage.PersistentCodex, Sent: true}},
		{"client update folded", "codex", persistentChange, persistentNative, persistentNative, 200, usage.PersistentInfo{Client: usage.PersistentCodex, Outbound: usage.PersistentCodex, Response: usage.PersistentCodex, Sent: true}},
		{"other disabled", "thirdparty", persistentNative, persistentNative, persistentNative, 200, usage.PersistentInfo{}},
		{"native no dispatch", "codex", persistentNative, persistentNative, "", 0, usage.PersistentInfo{Client: usage.PersistentCodex, Outbound: usage.PersistentCodex}},
		{"provider rejected", "codex", persistentNative, persistentNative, `{"error":{"type":"bad_request"}}`, 400, usage.PersistentInfo{Client: usage.PersistentCodex, Outbound: usage.PersistentCodex, Sent: true}},
		{"public echo", "compatible", persistentPublic, persistentPublic, persistentPublic, 200, usage.PersistentInfo{Client: usage.PersistentResponses, Outbound: usage.PersistentResponses, Response: usage.PersistentResponses, Sent: true, ClientClock: true, Clock: true}},
		{"public no clock", "codex", persistentPublic, `{"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"function","name":"clock","parameters":{"type":"clock"}}]}`, `{}`, 200, usage.PersistentInfo{Client: usage.PersistentResponses, Outbound: usage.PersistentResponses, Sent: true, ClientClock: true}},
		{"renewal", "codex", persistentRenewal, persistentRenewal, `{}`, 200, usage.PersistentInfo{Client: usage.PersistentResponses, Outbound: usage.PersistentResponses, ClientRenewal: true, OutboundRenewal: true, Sent: true}},
		{"removed renewal", "codex", persistentRenewal, `{}`, `{}`, 200, usage.PersistentInfo{Client: usage.PersistentResponses, ClientRenewal: true, Sent: true}},
		{"mixed settings", "codex", persistentPublic, `{"reasoning":{"effort":"high","experimental":{"persistent":{"deadline":"24h"}}}}`, `{}`, 200, usage.PersistentInfo{Client: usage.PersistentResponses, ClientClock: true, Outbound: usage.PersistentConflict, Sent: true}},
		{"reminder not proof", "codex", `{"input":[{"role":"developer","content":"<current_time_reminder>clock</current_time_reminder>"}]}`, `{"tools":[{"type":"clock"}]}`, `{"output":[{"type":"current_time_reminder"},{"type":"clock_call"},{"type":"clock_call_output"}]}`, 200, usage.PersistentInfo{}},
		{"last update wins", "codex", persistentNative, `{"reasoning":{"effort":"disabled"},"input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]}`, `{"reasoning":{"effort":"high"}}`, 200, usage.PersistentInfo{Client: usage.PersistentCodex, Sent: true}},
		{"no nested activation", "codex", `{"input":[{"type":"function_call_output","output":{"type":"configuration_update","reasoning":{"effort":"disabled"}}}]}`, `{}`, `{"output":[{"type":"message","content":[` + activatedItem + `]}]}`, 200, usage.PersistentInfo{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewUsageReporter(t.Context(), tc.provider, "model", nil)
			raw, out := []byte(tc.body), []byte(tc.out)
			r.SetCodexClientRequest(core.Request{Payload: raw}, core.Options{SourceFormat: translator.FormatOpenAIResponse}, usage.TransportHTTP)
			r.SetCodexOutbound(out, "openai-response")
			if tc.status > 0 {
				r.ObserveHTTPResponse(tc.status, nil)
				r.ObserveCodexResponse([]byte(tc.reply), "json")
			}
			clear(raw)
			clear(out)
			record := r.buildRecord(usage.Detail{}, tc.status != 200)
			if record.Persistent != tc.want || record.Execution.DeadlineAt != 0 || record.Execution.DeadlineReason != usage.DeadlineUnset {
				t.Fatalf("got %+v execution=%+v want %+v", record.Persistent, record.Execution, tc.want)
			}
		})
	}
}

func TestPersistentUsageRuleAndSteer(t *testing.T) {
	cfg := &config.Config{}
	cfg.Payload.Filter = []config.PayloadFilterRule{{Params: []string{"tools"}}}
	r := &UsageReporter{provider: "codex"}
	r.ObserveCodexPayload(cfg, []byte(persistentPublic), []byte(persistentPublic))
	if r.execution.Transform != 0 {
		t.Fatal("unchanged settings")
	}
	r.ObserveCodexPayload(cfg, []byte(persistentPublic), []byte(strings.Replace(persistentPublic, `"tools"`, `"other"`, 1)))
	if r.execution.Transform != usage.TransformPayload {
		t.Fatal("removed clock missing from policy evidence")
	}
	r.SetCodexSteer(CodexSteerReasoning([]byte(persistentPublic)))
	r.MarkCodexFrameSent()
	if !r.persistent.Clock || !r.persistent.ClientClock || !r.persistent.Sent || r.persistent.Outbound != usage.PersistentResponses {
		t.Fatal(r.persistent)
	}
	r.SetCodexSteer(CodexSteerReasoning([]byte(persistentChange)))
	if r.persistent.Sent || r.persistent.Clock || r.persistent.Outbound != usage.PersistentCodex {
		t.Fatal(r.persistent)
	}
}

func TestPersistentUsageStreamDoesNotPromoteEcho(t *testing.T) {
	r := &UsageReporter{provider: "codex", upstreamTransport: usage.TransportWebSocket}
	r.SetCodexOutbound([]byte(persistentNative), "codex")
	r.MarkCodexFrameSent()
	r.ObserveCodexResponse([]byte(`{"type":"response.created","response":{"reasoning":{"effort":"disabled"}}}`), "")
	for range 1000 {
		r.ObserveCodexResponse([]byte(`{"type":"response.output_text.delta","delta":"reasoning_deadline"}`), "")
	}
	if r.responseProtocol != usage.PersistentCodex || r.responseExecution.DeadlineAt != 0 || r.responseExecution.ResponsePersistent {
		t.Fatalf("echo %+v", r.responseExecution)
	}
	r.ObserveCodexResponse([]byte(`{"type":"response.output_item.done","item":`+activatedItem+`}`), "")
	r.ObserveCodexResponse([]byte(`{"type":"response.completed","response":{"status":"completed"}}`), "")
	rec := r.buildRecord(usage.Detail{}, false)
	if rec.Execution.DeadlineReason != usage.DeadlineActivated || rec.Execution.DeadlineAt != deadlineStamp || !rec.Persistent.Sent || rec.Persistent.Response != usage.PersistentCodex {
		t.Fatalf("%+v %+v", rec.Execution, rec.Persistent)
	}
}

func persistentHTTP(t *testing.T, cache *ResponseDeadlines, id, parent, body, reply string, mutate func(*UsageReporter, *http.Request)) usage.Record {
	t.Helper()
	r := &UsageReporter{provider: "thirdparty", authID: "slot", authIndex: "key", apiKey: "client", model: "gpt", requestedAt: time.Unix(deadlineStamp-3600, 0), upstreamTransport: usage.TransportHTTP}
	r.correlation.SessionID = "session"
	request, err := http.NewRequest(http.MethodPost, "https://test.invalid/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer test")
	if mutate != nil {
		mutate(r, request)
	}
	if body == "" {
		body = persistentPublic
	}
	if parent != "" {
		body = fmt.Sprintf(`{"previous_response_id":%q,%s`, parent, body[1:])
	}
	r.SetCodexOutbound([]byte(body), "openai-response")
	r.BindResponseDeadlines(request, cache)
	r.ObserveHTTPResponse(200, nil)
	msg := []byte(fmt.Sprintf(`{"id":%q,"status":"completed"%s}`, id, reply))
	r.ObserveCodexResponse(msg, "json")
	clear(msg)
	return r.buildRecord(usage.Detail{}, false)
}

func TestPersistentUsageContinuation(t *testing.T) {
	var cache ResponseDeadlines
	activated := `,"output":[` + activatedItem + `]`
	first := persistentHTTP(t, &cache, "a", "", "", activated, nil)
	if first.Execution.DeadlineReason != usage.DeadlineActivated {
		t.Fatal(first.Execution)
	}
	for _, tc := range []struct {
		id, parent, body, response string
		want                       usage.DeadlineReason
	}{
		{"b", "a", "", "", usage.DeadlineInherited},
		{"c", "b", persistentRenewal, `,"previous_response_id":"b"`, usage.DeadlineInherited},
		{"d", "a", persistentRenewal, `,"output":[{"type":"reasoning_deadline","reason":"updated","deadline":"2030-01-02T00:00:00Z"}]`, usage.DeadlineUpdated},
		{"e", "d", "", "", usage.DeadlineInherited},
		{"sibling", "a", "", "", usage.DeadlineInherited},
		{"same", "a", persistentRenewal, strings.Replace(activated, "activated", "updated", 1), usage.DeadlineInherited},
		{"wrong", "a", "", `,"previous_response_id":"z"`, 0},
		{"empty", "a", "", `,"previous_response_id":null`, 0},
		{"bad", "no-link", "", "", 0},
		{"fresh", "a", `{"input":[{"role":"user","content":"new task"}]}`, "", 0},
		{"fresh_string", "a", `{"input":"new"}`, "", 0},
		{"changed", "a", `{"reasoning":{"effort":"high"}}`, "", 0},
		{"renewed_without_proof", "wrong", persistentRenewal, "", 0},
	} {
		r := persistentHTTP(t, &cache, tc.id, tc.parent, tc.body, tc.response, nil)
		if r.Execution.DeadlineReason != tc.want {
			t.Errorf("%s: %+v", tc.id, r.Execution)
		}
		if tc.id == "e" && r.Execution.DeadlineAt != deadlineStamp+86400 || tc.id == "sibling" && r.Execution.DeadlineAt != deadlineStamp {
			t.Errorf("mixed branches: %+v", r.Execution)
		}
	}
	for name, mutate := range map[string]func(*UsageReporter, *http.Request){
		"expired":    func(r *UsageReporter, _ *http.Request) { r.requestedAt = time.Unix(deadlineStamp, 0) },
		"session":    func(r *UsageReporter, _ *http.Request) { r.correlation.SessionID = "another" },
		"no-session": func(r *UsageReporter, _ *http.Request) { r.correlation.SessionID = "" },
		"auth":       func(r *UsageReporter, _ *http.Request) { r.authID = "new" },
		"model":      func(r *UsageReporter, _ *http.Request) { r.model = "other" },
		"client":     func(r *UsageReporter, _ *http.Request) { r.apiKey = "another" },
		"key":        func(_ *UsageReporter, q *http.Request) { q.Header.Set("Authorization", "Bearer other") },
		"host":       func(_ *UsageReporter, q *http.Request) { q.URL.Host = "another.invalid" },
	} {
		if got := persistentHTTP(t, &cache, name, "a", "", "", mutate).Execution; got.DeadlineAt != 0 {
			t.Errorf("%s crossed boundary %+v", name, got)
		}
	}
}

func TestPersistentDeadlineBoundedParallel(t *testing.T) {
	var c ResponseDeadlines
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 100 {
				id := fmt.Sprintf("r%d.%d", i, j)
				l := responseDeadlineLink{cache: &c, scope: deadlineID("same"), id: deadlineID(id)}
				e := usage.ExecutionInfo{DeadlineAt: deadlineStamp, Status: usage.StatusCompleted}
				l.settle(&e, time.Unix(deadlineStamp-1, 0))
			}
		}()
	}
	wg.Wait()
	if len(c.order) != maxResponseDeadlines || len(c.links) != maxResponseDeadlines {
		t.Fatal("unbounded links")
	}
}

func TestPersistentUsageChatTranslation(t *testing.T) {
	const chat = `{"reasoning_effort":"persistent","messages":[]}`
	const responses = `{"reasoning":{"effort":"persistent"},"input":[]}`
	for _, transport := range []usage.Transport{usage.TransportHTTP, usage.TransportSSE} {
		codex := &UsageReporter{provider: "codex"}
		codex.SetCodexClientRequest(core.Request{Payload: []byte(chat)}, core.Options{SourceFormat: translator.FormatOpenAI}, transport)
		codex.SetCodexOutbound([]byte(responses), "openai")
		if codex.persistent.Client != usage.PersistentExplicit || codex.persistent.Client != codex.persistent.Outbound {
			t.Fatal(codex.persistent)
		}
		for _, from := range []translator.Format{translator.FormatOpenAI, translator.FormatOpenAIResponse} {
			r := &UsageReporter{provider: "thirdparty"}
			body := []byte(chat)
			if from == translator.FormatOpenAIResponse {
				body = []byte(responses)
			}
			r.SetCompatChatRequest(core.Request{Payload: body}, core.Options{SourceFormat: from}, []byte(chat), transport)
			r.ObserveHTTPResponse(200, nil)
			r.ObserveCompatChatEffort([]byte(`{"choices":[{"delta":{"reasoning_effort":"persistent"}}]}`))
			if r.responseProtocol != usage.PersistentUnset {
				t.Error("marked response from generated content")
			}
			r.ObserveCompatChatEffort([]byte(chat))
			got := r.buildRecord(usage.Detail{}, false)
			if got.Persistent != (usage.PersistentInfo{Client: usage.PersistentExplicit, Outbound: usage.PersistentExplicit, Response: usage.PersistentExplicit, Sent: true}) {
				t.Fatalf("%v %v: %+v", from, transport, got.Persistent)
			}
		}
	}
}
