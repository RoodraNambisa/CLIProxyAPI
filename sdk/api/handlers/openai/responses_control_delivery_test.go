package openai

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/tidwall/gjson"
)

const (
	deliverySteer     = `{"type":"response.steer","event_id":"late","previous_response_id":"r1","input":"one more"}`
	deliveryCompleted = `{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`
)

// Pause the handler after it has read the control but before it submits it.
// The upstream reader can finish independently of this access check.
type controlDeliveryGate struct {
	access.Provider
	entered chan struct{}
	resume  chan struct{}
}

func (g *controlDeliveryGate) Authenticate(ctx context.Context, r *http.Request) (*access.Result, *access.AuthError) {
	close(g.entered)
	select {
	case <-g.resume:
		return g.Provider.Authenticate(ctx, r)
	case <-ctx.Done():
		return nil, access.NewInvalidCredentialError()
	}
}

func (f *steeringFixture) raceSteerWithTerminal(control, terminal string, used int) {
	f.t.Helper()
	gate := &controlDeliveryGate{Provider: f.access, entered: make(chan struct{}), resume: make(chan struct{})}
	f.handler.WebsocketAccess.SetProviders([]access.Provider{gate})
	defer func() {
		f.handler.WebsocketAccess.SetProviders([]access.Provider{f.access})
		close(gate.resume)
	}()

	f.send(f.client, control)
	select {
	case <-gate.entered:
	case <-time.After(4 * time.Second):
		f.t.Fatal("handler did not start processing the steer")
	}
	f.send(f.upstream, terminal)
	// The released upstream lease confirms that the reader settled this turn.
	f.checkTraffic(0, used)
}

// A fresh create is a wire-order barrier. A replayed steer would arrive first.
func (f *steeringFixture) sendFreshCreate() {
	f.t.Helper()
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":"fresh"}`)
	next := gjson.Parse(f.read(f.upstream, "response.create"))
	if next.Get("previous_response_id").Exists() || next.Get("input.#").Int() != 1 || next.Get("input.0.content").Str != "fresh" {
		f.t.Fatal("unexpected history or input on the next create")
	}
}

func TestResponsesControlDeliveryFailedParentWithReusedID(t *testing.T) {
	for _, tc := range []struct{ name, terminal string }{
		{"done", `{"type":"response.done","response":{"id":"r1","status":"failed","error":{"code":"invalid_request_error","message":"fixture"}}}`},
		{"completed", `{"type":"response.completed","response":{"id":"r1","status":"failed","error":{"code":"invalid_request_error","message":"fixture"}}}`},
		{"body_error", `{"type":"response.done","response":{"id":"r1","status":"completed"},"body":{"error":{"code":"invalid_request_error","message":"fixture"}}}`},
		{"error_status", `{"type":"response.completed","response":{"id":"r1","status":"completed","status_code":400}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, 5)
			defer f.closeAndWait()
			f.forward(deliveryCompleted)
			f.checkTraffic(0, 1)

			// Only the first turn succeeded. The second turn must not inherit
			// permission to steer just because the peer repeated its ID.
			f.sendFreshCreate()
			f.forward(`{"type":"response.created","response":{"id":"r1"}}`)
			f.raceSteerWithTerminal(deliverySteer, tc.terminal, 2)
			f.sendFreshCreate()
			rejections := 0
			for range 2 {
				if gjson.Get(f.read(f.client, "error"), "event_id").Str == "late" {
					rejections++
				}
			}
			if rejections != 1 {
				t.Fatal("expected exactly one rejection for the steer and one failure for the parent")
			}
			f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[]}}`)
			f.checkTraffic(0, 3)
		})
	}
}

func TestResponsesControlDeliveryRejectsBeforeUnusableTerminal(t *testing.T) {
	const untagged = `{"type":"response.steer","previous_response_id":"r1","input":"follow up"}`
	for _, tc := range []struct{ name, control, terminal, event string }{
		{"incomplete_done", untagged, `{"type":"response.done","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[]}}`, "response.incomplete"},
		{"incomplete_completed", untagged, `{"type":"response.completed","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[]}}`, "response.incomplete"},
		{"different_id", deliverySteer, `{"type":"response.completed","response":{"id":"other","status":"completed","output":[]}}`, "response.completed"},
		{"missing_id", deliverySteer, `{"type":"response.done","response":{"status":"completed","output":[]}}`, "response.completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, 4)
			defer f.closeAndWait()
			f.raceSteerWithTerminal(tc.control, tc.terminal, 1)
			// An untagged error after the terminal would be consumed by the
			// next request. Reject the control while its parent is still visible.
			rejection := gjson.Parse(f.read(f.client, "error"))
			if rejection.Get("status").Int() != http.StatusBadRequest || rejection.Get("event_id").Str != gjson.Get(tc.control, "event_id").Str {
				t.Fatal("unexpected control rejection")
			}
			f.read(f.client, tc.event)
			f.sendFreshCreate()
			f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
			f.checkTraffic(0, 2)
		})
	}
}

func TestResponsesControlDeliveryReadmissionErrorKeepsEventID(t *testing.T) {
	for _, tc := range []struct {
		name, control string
		limit, status int
	}{
		{"request_limit", deliverySteer, 1, http.StatusTooManyRequests},
		{"image_policy", steerWithImage, 4, http.StatusUnprocessableEntity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, tc.limit)
			defer f.closeAndWait()
			if tc.control == steerWithImage {
				f.reloadImagePolicy("error", 0)
			}
			f.raceSteerWithTerminal(tc.control, deliveryCompleted, 1)
			f.read(f.client, "response.completed")
			rejection := gjson.Parse(f.read(f.client, "error"))
			if got := rejection.Get("status").Int(); got != int64(tc.status) {
				t.Fatalf("rejection status = %d, want %d", got, tc.status)
			}
			if got, want := rejection.Get("event_id").Str, gjson.Get(tc.control, "event_id").Str; got != want {
				t.Fatalf("rejection event_id = %q, want %q", got, want)
			}
			if tc.limit == 1 {
				// The same limit still applies to a fresh create. Its failure
				// must not inherit the rejected control's correlation ID.
				f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":"fresh"}`)
				if next := gjson.Parse(f.read(f.client, "error")); next.Get("event_id").Exists() {
					t.Fatal("control event ID leaked into a later request")
				}
				f.checkTraffic(0, 1)
			}
		})
	}
}

func TestResponsesControlDeliverySteerExactlyOnceBeforeAppend(t *testing.T) {
	for _, kind := range []string{"response.completed", "response.done"} {
		t.Run(kind, func(t *testing.T) {
			f := newSteeringFixture(t, true, 5)
			defer f.closeAndWait()
			f.raceSteerWithTerminal(deliverySteer, `{"type":"`+kind+`","response":{"id":"r1","status":"completed","error":null,"output":[]}}`, 1)
			f.send(f.client, `{"type":"response.append","input":[{"role":"user","content":"appended"}]}`)
			f.read(f.client, "response.completed")
			if got := f.read(f.upstream, "response.steer"); got != deliverySteer {
				t.Fatal("queued steer changed in transit")
			}
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
			f.forward(`{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)

			// The next upstream frame must be the append against the successor.
			next := gjson.Parse(f.read(f.upstream, "response.create"))
			if next.Get("previous_response_id").Str != "r2" || next.Get("input.#").Int() != 1 || next.Get("input.0.content").Str != "appended" {
				t.Fatal("append did not follow the steered response exactly once")
			}
			f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[]}}`)
			f.checkTraffic(0, 3)
			if f.connections.Load() != 1 {
				t.Fatal("steer moved to a replacement connection")
			}
		})
	}
}
