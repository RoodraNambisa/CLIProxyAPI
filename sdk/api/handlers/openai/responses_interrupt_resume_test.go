package openai

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func (f *steeringFixture) interruptResponse(id string, tokens int) {
	f.t.Helper()
	f.control(fmt.Sprintf(`{"type":"response.interrupt","response_id":%q,"mode":"discard_partial_items"}`, id))
	f.forward(fmt.Sprintf(`{"type":"response.interrupt.accepted","response_id":%q}`, id))
	f.forward(fmt.Sprintf(`{"type":"response.output_item.interrupted","response_id":%q}`, id))
	f.forward(fmt.Sprintf(`{"type":"response.incomplete","response":{"id":%q,"status":"incomplete","incomplete_details":{"reason":"interrupted"},"usage":{"total_tokens":%d},"output":[{"type":"function_call","call_id":"partial","name":"discard","arguments":"{}"}]}}`, id, tokens))
}

func TestResponsesResumeInterruptedParent(t *testing.T) {
	for _, steering := range []bool{true, false} {
		for _, first := range []bool{true, false} {
			t.Run(fmt.Sprintf("steering=%t/first=%t", steering, first), func(t *testing.T) {
				f := newSteeringUsageFixture(t, steering, 10, "raw", `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"old-input"}]}`)
				defer f.closeAndWait()
				id := "r1"
				if !first {
					f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":3}}}`)
					f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":[{"role":"user","content":"second"}]}`)
					f.read(f.upstream, "response.create")
					f.forward(`{"type":"response.created","response":{"id":"r2","output":[]}}`)
					id = "r2"
				}
				f.interruptResponse(id, 7)
				f.checkDeliveredInterrupt(id)
				f.send(f.client, fmt.Sprintf(`{"type":"response.create","model":"gpt-5.4","previous_response_id":%q,"input":[{"role":"user","content":"new-input"}]}`, id))
				got := f.read(f.upstream, "response.create")
				if gjson.Get(got, "previous_response_id").Str != id || gjson.Get(got, "input.#").Int() != 1 || gjson.Get(got, "input.0.content").Str != "new-input" || strings.Contains(got, "old-input") || strings.Contains(got, "partial") {
					t.Fatal("continuation must contain only the incoming delta and explicit parent")
				}
				f.forward(`{"type":"response.created","response":{"id":"child"}}`)
				f.forward(`{"type":"response.completed","response":{"id":"child","status":"completed","output":[],"usage":{"total_tokens":11}}}`)
				cnt := 2
				if !first {
					cnt++
				}
				f.checkTraffic(0, cnt)
				for i := 0; i < cnt; i++ {
					select {
					case r := <-f.stats.events:
						if r.Failed {
							t.Fatal("control marked as failure")
						}
						if i == cnt-2 && r.Execution.WSInterrupt != core.WSInterruptAccepted {
							t.Errorf("missing receipt: %+v", r.Execution)
						}
						if i == cnt-1 && (r.Execution.WSRecoveryReason != core.WSRecoveryReasonInterrupted || r.Execution.WSRecovery != usage.WSRecoveryResumed) {
							t.Errorf("missing recovery: %+v", r.Execution)
						}
						if i == cnt-2 && (r.Execution.IncompleteReason != usage.IncompleteInterrupted || r.Execution.Status != usage.StatusIncomplete || r.Detail.TotalTokens != 7) {
							t.Fatal("interruption accounting lost")
						}
						if i == cnt-1 && (r.Detail.TotalTokens != 11 || r.Execution.Status != usage.StatusCompleted) {
							t.Fatal("continuation accounting lost")
						}
					case <-time.After(3 * time.Second):
						t.Fatal("missing usage")
					}
				}
				if f.connections.Load() != 1 {
					t.Fatal("redialed upstream")
				}
				f.send(f.client, fmt.Sprintf(`{"type":"response.create","model":"gpt-5.4","previous_response_id":%q,"input":[]}`, id))
				if gjson.Get(f.read(f.client, "error"), "error.code").Str != "previous_response_not_found" {
					t.Fatal("expired interrupted reference was not rejected")
				}
			})
		}
	}
}

func TestResponsesResumeRejectsForeignOwner(t *testing.T) {
	var epoch atomic.Uint64
	c := &responsesWebsocketConversation{affinity: &session.BindingSignal{}}
	parent := interruptedResponse{scope: c.scope.Key(), id: "r", binding: core.WebsocketBinding{AuthID: "a", InstanceID: "one"}, model: "m"}
	check := func(auth, version, model string) bool {
		return parent.matches(c, []byte(fmt.Sprintf(`{"model":%q}`, model)), auth, version, &epoch)
	}
	if !check("a", "one", "m") || check("a", "two", "m") || check("b", "one", "m") || check("a", "one", "other") {
		t.Fatal("credential or model was not checked")
	}
	epoch.Add(1)
	if check("a", "one", "m") {
		t.Fatal("new epoch reused a stale ID")
	}
	parent.epoch = epoch.Load()
	c.scope.ThreadID = "other"
	if check("a", "one", "m") {
		t.Fatal("cross-thread interrupted parent")
	}
	c.scope.ThreadID = ""
	c.affinity.Revoke()
	if check("a", "one", "m") {
		t.Fatal("manual unbind did not invalidate parent")
	}
}

func TestResponsesResumeWithoutSuccessfulTranscript(t *testing.T) {
	f := newSteeringFixture(t, false, 6)
	defer f.closeAndWait()
	f.interruptResponse("r1", 7)
	f.send(f.client, `{"type":"response.append","previous_response_id":"r1","input":[{"role":"user","content":"first"}]}`)
	if got := f.read(f.upstream, "response.create"); gjson.Get(got, "previous_response_id").Str != "r1" || gjson.Get(got, "model").Str != "gpt-5.4" {
		t.Fatal("missing model on first continuation")
	}
	f.forward(`{"type":"response.created","response":{"id":"second"}}`)
	f.interruptResponse("second", 5)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"second","input":[]}`)
	if got := f.read(f.upstream, "response.create"); gjson.Get(got, "previous_response_id").Str != "second" {
		t.Fatal("consecutive interruptions lost the next ID")
	}
	f.forward(`{"type":"response.completed","response":{"id":"finished","output":[],"status":"completed"}}`)
	f.checkTraffic(0, 3)
}

func TestResponsesResumeDoesNotAllowIdleSteerOrForeignModel(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		steering  bool
	}{
		{"steer", `{"type":"response.steer","previous_response_id":"r1","input":"next"}`, true},
		{"model", `{"type":"response.create","previous_response_id":"r1","input":[],"model":"gpt-5.5"}`, false},
		{"invalid_model", `{"type":"response.create","previous_response_id":"r1","input":[],"model":null}`, false},
		{"scope", `{"type":"response.create","previous_response_id":"r1","input":[],"model":"gpt-5.4","client_metadata":{"x-codex-turn-metadata":{"thread_id":"foreign"}}}`, false},
		{"space", `{"type":"response.create","previous_response_id":" r1","input":[],"model":"gpt-5.4"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, tc.steering, 6)
			defer f.closeAndWait()
			f.interruptResponse("r1", 7)
			f.send(f.client, tc.raw)
			if gjson.Get(f.read(f.client, "error"), "error.code").Str != "previous_response_not_found" {
				t.Fatal("wrong rejection")
			}
			f.checkTraffic(0, 1)
		})
	}
}

func TestResponsesResumeReusedIDDoesNotReviveOlderSuccess(t *testing.T) {
	f := newSteeringFixture(t, false, 9)
	defer f.closeAndWait()
	f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":[]}`)
	f.read(f.upstream, "response.create")
	f.forward(`{"type":"response.created","response":{"id":"r1","output":[]}}`)
	f.interruptResponse("r1", 3)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":[]}`)
	f.read(f.upstream, "response.create")
	f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[]}}`)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":[]}`)
	if gjson.Get(f.read(f.client, "error"), "error.code").Str != "previous_response_not_found" {
		t.Fatal("stale ID was still routed")
	}
}

func TestResponsesResumeRejectedInterruptKeepsCompletedResponse(t *testing.T) {
	f := newSteeringUsageFixture(t, false, 8, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
	defer f.closeAndWait()
	f.control(`{"type":"response.interrupt","response_id":"r1","mode":"discard_partial_items"}`)
	f.forward(`{"type":"response.interrupt.failed","response_id":"r1","error":{"code":"interrupt_not_supported"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":5}}}`)
	select {
	case r := <-f.stats.events:
		if r.Failed || r.Execution.WSInterrupt != core.WSInterruptRejected || r.Execution.Status != usage.StatusCompleted {
			t.Fatalf("unexpected interruption outcome %+v", r.Execution)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing usage")
	}
	f.send(f.client, `{"type":"response.create","previous_response_id":"r1","model":"gpt-5.4","input":[]}`)
	if gjson.Get(f.read(f.upstream, "response.create"), "previous_response_id").Str != "r1" {
		t.Fatal("lost successful reference")
	}
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[],"usage":{"total_tokens":7}}}`)
	select {
	case r := <-f.stats.events:
		if r.Execution.WSInterrupt != 0 || r.Execution.WSRecoveryReason != 0 || r.Execution.WSRecovery != 0 {
			t.Fatal("receipt leaked to later response")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing second usage")
	}
}

// An HTTP cancellation or an affinity change can require the client to
// resend everything. This never grants a reusable upstream reference.
func TestResponsesInterruptWithoutReusableConnection(t *testing.T) {
	for _, reason := range []string{"http_cancel", "unbind"} {
		t.Run(reason, func(t *testing.T) {
			socket := &responsesSocket{lastTerminalID: "reused"}
			conn := &responsesWebsocketConnection{socket: socket}
			c := &responsesWebsocketConversation{
				lastRequest:    []byte(`{"model":"m","input":[{"role":"user","content":"first"}]}`),
				lastResponseID: "reused", lastDelivered: true,
				pinnedAuthID: "a", lastAttemptedAuthID: "a", affinity: new(session.BindingSignal),
			}
			var turn core.WebsocketTurn
			if reason == "unbind" {
				turn.Bind(core.WebsocketBinding{AuthID: "a"}, func([]byte) error { return nil })
				turn.Observe("response.created", []byte(`{"response":{"id":"reused"}}`))
				if err := turn.Submit([]byte(`{"type":"response.interrupt","response_id":"reused"}`), func(core.WebsocketBinding, bool) error { return nil }); err != nil {
					t.Fatal(err)
				}
				turn.Observe("response.incomplete", []byte(`{"type":"response.incomplete","response":{"id":"reused","status":"incomplete","incomplete_details":{"reason":"interrupted"}}}`))
				c.affinity.Revoke()
			} else {
				turn.LocalInterrupt.Store(true)
			}
			conn.rememberInterruption(c, &turn, "m", responsesWebsocketTurnInput{})
			if conn.conversations.resume != nil || c.ownsResponse("reused") {
				t.Error("interrupted reference was routable without the original binding")
			}
			full := []byte(`{"type":"response.create","model":"m","input":[{"role":"user","content":"first"},{"role":"user","content":"next"}]}`)
			out, _, failure := socket.normalize(full, c, false)
			if failure != nil || gjson.GetBytes(out, "input.#").Int() != 2 {
				t.Fatal("duplicated user input after nonresumable interruption")
			}
		})
	}
}
