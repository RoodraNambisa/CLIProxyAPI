package openai

import (
	"fmt"
	"strings"
	"testing"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

func TestResponsesWebsocketSteerDuplicateParentUsage(t *testing.T) {
	for _, size := range []int{1024, 1025} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := newSteeringFixture(t, true, 4)
			defer f.closeAndWait()
			f.forward(deliveryCompleted)
			f.sendFreshCreate()
			id := strings.Repeat("x", size)
			f.forward(fmt.Sprintf(`{"type":"response.created","response":{"id":%q}}`, id))
			f.control(fmt.Sprintf(`{"type":"response.steer","previous_response_id":%q,"input":"go"}`, id))
			f.forward(fmt.Sprintf(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":%q}}`, id))
			parent := fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"status":"completed","usage":{"total_tokens":3},"output":[]}}`, id)
			f.forward(parent)
			f.forward(fmt.Sprintf(`{"type":"response.created","response":{"id":"r3","previous_response_id":%q}}`, id))
			f.send(f.upstream, parent)
			f.send(f.upstream, `{"type":"response.completed","response":{"id":"r3","status":"completed","usage":{"total_tokens":9},"output":[]}}`)
			if reply := f.read(f.client, "response.completed"); gjson.Get(reply, "response.id").Str != "r3" {
				t.Error("duplicate parent terminal ended the successor")
			}
			f.checkTraffic(0, 3)
			for i, want := range []int64{0, 3, 9} {
				select {
				case record := <-f.stats.events:
					if got := record.Detail.TotalTokens; got != want {
						t.Fatalf("usage record %d: got %d tokens, want %d", i, got, want)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("missing usage record")
				}
			}
		})
	}
}

func TestResponsesWebsocketSteerRejectedBeforeProjectedFailure(t *testing.T) {
	const control = `{"type":"response.steer","previous_response_id":"r1","input":"go"}`
	for _, tc := range []struct{ name, terminal string }{
		{"body_error", `{"type":"response.done","response":{"id":"r1","status":"completed"},"body":{"error":{"code":"invalid_request_error","message":"fixture"}}}`},
		{"response_status", `{"type":"response.completed","response":{"id":"r1","status":"completed","status_code":400}}`},
		{"top_status", `{"type":"response.done","status":400,"response":{"id":"r1","status":"completed"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, 4)
			defer f.closeAndWait()
			f.raceSteerWithTerminal(control, tc.terminal, 1)
			f.sendFreshCreate()
			// A control without an event ID must be rejected before the parent ends.
			first := gjson.Parse(f.read(f.client, "error"))
			second := gjson.Parse(f.read(f.client, "error"))
			if first.Get("error.message").Str != core.ErrNoActiveResponse.Error() || first.Get("event_id").Exists() ||
				second.Get("error.message").Str == core.ErrNoActiveResponse.Error() || second.Get("status").Int() != 400 {
				t.Fatal("expected the untagged rejection before the parent failure")
			}
			f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
			f.checkTraffic(0, 2)
		})
	}
}

func TestResponsesWebsocketSteerAckCorrelation(t *testing.T) {
	const firstACK = `{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`
	const next = `{"type":"response.steer","event_id":"second","previous_response_id":"r2","input":"go"}`
	const unnamed = `{"type":"response.steer.accepted","steer":{"id":"s2"}}`
	for _, tc := range []struct {
		name     string
		receipts []string
		matched  bool
	}{
		{"repeated", []string{firstACK}, false},
		{"foreign_pending", []string{`{"type":"response.steer.pending","steer":{"id":"s1","previous_response_id":"r1"}}`}, false},
		{"foreign_failed", []string{`{"type":"response.steer.failed","steer":{"id":"s1","previous_response_id":"r1"}}`}, false},
		{"missing_parent", []string{unnamed}, false},
		{"missing_id", []string{`{"type":"response.steer.accepted","steer":{"previous_response_id":"r2"}}`}, false},
		{"wrong_id", []string{unnamed, `{"type":"response.steer.accepted","steer":{"id":"other","previous_response_id":"r2"}}`}, false},
		{"matched", []string{`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r2"}}`}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, 4)
			defer f.closeAndWait()
			f.control(`{"type":"response.steer","previous_response_id":"r1","input":"first"}`)
			f.forward(firstACK)
			f.forward(deliveryCompleted)
			f.forward(`{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`)
			f.raceSteerWithTerminal(next, `{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`, 2)
			f.read(f.client, "response.completed")
			if f.read(f.upstream, "response.steer") != next {
				t.Fatal("queued control changed in transit")
			}
			for _, receipt := range tc.receipts {
				f.forward(receipt)
			}
			f.send(f.upstream, `{"type":"response.failed","response":{"status":"failed","error":{"code":"invalid_request_error","message":"fixture"}}}`)
			reply := gjson.Parse(f.read(f.client, "error"))
			event := reply.Get("event_id")
			if reply.Get("error.message").Str != "fixture" || (tc.matched && event.Exists()) || (!tc.matched && event.Str != "second") {
				t.Fatal("only the current steer acknowledgement may release its event ID")
			}
			f.checkTraffic(0, 3)
		})
	}
}

func TestResponsesWebsocketSteerParentlessFailureSettles(t *testing.T) {
	f := newSteeringFixture(t, true, 4)
	defer f.closeAndWait()
	f.forward(deliveryCompleted)
	f.control(deliverySteer)
	f.forward(`{"type":"response.steer.failed","steer":{"id":"s1"},"error":{"message":"fixture"}}`)
	f.checkTraffic(0, 2)
	// The failed receipt ends the idle turn without a second, synthetic error.
	f.sendFreshCreate()
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
	f.checkTraffic(0, 3)
}
