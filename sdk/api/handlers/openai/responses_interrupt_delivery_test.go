package openai

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/tidwall/gjson"
)

func TestResponsesInterruptHistoryIsConnectionLocalAndBounded(t *testing.T) {
	var socket, other responsesSocket
	interrupt := func(id string) []byte {
		return []byte(fmt.Sprintf(`{"type":"response.interrupt","response_id":%q}`, id))
	}
	for i := 0; i <= len(socket.recentTerminals); i++ {
		socket.activeID = fmt.Sprintf("r%d", i)
		socket.recordTerminal(socket.activeID, true)
	}
	if socket.completedInterrupt(interrupt("r0")) || !socket.completedInterrupt(interrupt("r1")) ||
		!socket.completedInterrupt(interrupt("r8")) || other.completedInterrupt(interrupt("r8")) {
		t.Fatal("completed IDs should only match the last eight terminals of this socket")
	}
	socket.activeID = "r8"
	if socket.completedInterrupt(interrupt("r8")) {
		t.Fatal("a new active turn must take precedence over an old ID")
	}
	socket.recordTerminal("wrong", true)
	if socket.completedInterrupt(interrupt("wrong")) || socket.lastTerminalOK {
		t.Fatal("a mismatched terminal was remembered")
	}
	oversize := strings.Repeat("x", 1025)
	socket.recordTerminal(oversize, true)
	if socket.completedInterrupt(interrupt(oversize)) || !socket.completedInterrupt(interrupt("r1")) {
		t.Fatal("oversized IDs must not be retained or evict valid history")
	}
	if socket.completedInterrupt([]byte(`{"type":"response.steer","response_id":"r1"}`)) {
		t.Fatal("completed IDs acknowledge interrupts only")
	}
	for _, value := range []string{"1", "true", "null", `{"id":"r2"}`} {
		turn := newResponsesWebsocketToolCacheTurn(nil)
		turn.recordResponse([]byte(`{"type":"response.completed","response":{"id":` + value + `}}`))
		if turn.responseID != "" {
			t.Fatalf("non-string response ID %s became an interrupt target", value)
		}
	}
}

// The unknown ID is a wire-order barrier. Its rejection must be the only
// error, even when the handler is still draining the preceding turn.
func (f *steeringFixture) checkDeliveredInterrupt(id string) {
	f.t.Helper()
	f.send(f.client, fmt.Sprintf(`{"type":"response.interrupt","response_id":%q,"event_id":"settled"}`, id))
	f.send(f.client, `{"type":"response.interrupt","response_id":"unknown","event_id":"foreign"}`)
	reply := gjson.Parse(f.read(f.client, "error"))
	if reply.Get("status").Int() != http.StatusBadRequest || reply.Get("event_id").Str != "foreign" {
		f.t.Fatalf("only the unknown interrupt should be rejected, got %s", reply.Raw)
	}
}

func TestResponsesInterruptAfterSteerReadAhead(t *testing.T) {
	f := newSteeringFixture(t, true, 4)
	defer f.closeAndWait()
	f.control(deliverySteer)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)

	// Hold dispatch while r1 is still the only response the client has
	// seen. The upstream reader can settle both r1 and its successor.
	func() {
		gate := &controlDeliveryGate{Provider: f.access, entered: make(chan struct{}), resume: make(chan struct{})}
		f.handler.WebsocketAccess.SetProviders([]access.Provider{gate})
		defer func() {
			f.handler.WebsocketAccess.SetProviders([]access.Provider{f.access})
			close(gate.resume)
		}()
		f.send(f.client, `{"type":"response.interrupt","response_id":"r1","event_id":"parent-stop"}`)
		select {
		case <-gate.entered:
		case <-time.After(4 * time.Second):
			t.Fatal("handler did not start processing the parent interrupt")
		}
		f.send(f.upstream, deliveryCompleted)
		f.send(f.upstream, `{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`)
		f.send(f.upstream, `{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
		f.checkTraffic(0, 2)
	}()

	for _, want := range []struct{ kind, id string }{
		{"response.completed", "r1"},
		{"response.created", "r2"},
		{"response.completed", "r2"},
	} {
		frame := f.read(f.client, want.kind)
		if got := gjson.Get(frame, "response.id").Str; got != want.id {
			t.Fatalf("%s belongs to %q, want %q", want.kind, got, want.id)
		}
	}
	// An interrupt misrouted to the successor would arrive before this create.
	f.sendFreshCreate()
	f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[]}}`)
}

func TestResponsesInterruptAfterTerminalOnly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		steering bool
	}{{"ordinary", false}, {"steering", true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, tc.steering, 4)
			defer f.closeAndWait()
			f.forward(deliveryCompleted)
			f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"fresh"}]}`)
			f.read(f.upstream, "response.create")
			// This turn has a valid terminal ID but no response.created frame.
			f.forward(`{"type":"response.completed","response":{"id":"only","status":"completed","output":[]}}`)
			f.checkDeliveredInterrupt("only")
		})
	}
}

func TestResponsesInterruptAfterLocalPrewarm(t *testing.T) {
	f := newSteeringFixture(t, false, 4)
	defer f.closeAndWait()
	f.forward(deliveryCompleted)
	// Changing models prevents reuse of the prior incremental route.
	f.send(f.client, `{"type":"response.create","model":"gpt-5.5","generate":false,"input":[]}`)
	id := gjson.Get(f.read(f.client, "response.created"), "response.id").Str
	if completed := f.read(f.client, "response.completed"); id == "" || gjson.Get(completed, "response.id").Str != id {
		t.Fatal("missing or mismatched prewarm response ID")
	}
	f.checkDeliveredInterrupt(id)
}

func TestResponsesInterruptAfterProjectedFailure(t *testing.T) {
	f := newSteeringFixture(t, true, 4)
	defer f.closeAndWait()
	f.send(f.upstream, `{"type":"response.failed","response":{"id":"r1","status":"failed","error":{"code":"invalid_request_error","message":"fixture"}}}`)
	// The executor converts this terminal into a top-level error. Consume
	// that error before checking for a spurious second rejection.
	failure := f.read(f.client, "error")
	if gjson.Get(failure, "error.code").Str != "invalid_request_error" {
		t.Fatalf("unexpected parent failure: %s", failure)
	}
	f.checkDeliveredInterrupt("r1")
}
