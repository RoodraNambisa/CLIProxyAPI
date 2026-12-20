package openai

import (
	"fmt"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func TestResponsesWebsocketSteerSuccessorAfterReplayedCreate(t *testing.T) {
	const repeated = `{"type":"response.created","response":{"id":"r1"}}`
	const child = `{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`
	const incomplete = `{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"steered"}}}`
	for _, tc := range []struct {
		name, terminal, stale, child string
	}{
		{"parent", deliveryCompleted, repeated, child},
		{"foreign", deliveryCompleted, `{"type":"response.created","response":{"id":"other","previous_response_id":"foreign"}}`, `{"type":"response.created","response":{"id":"r2"}}`},
		{"no terminal id", incomplete, repeated, child},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, 3)
			defer f.closeAndWait()
			f.control(deliverySteer)
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
			f.forward(tc.terminal)
			// These frames remain visible but cannot claim the next control.
			f.forward(`{"type":"response.created","response":{}}`)
			f.forward(tc.stale)
			f.forward(tc.child)
			f.control(`{"type":"response.steer","previous_response_id":"r2","input":"more"}`)
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r2"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
			f.forward(repeated)
			f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
			f.send(f.client, `{"type":"response.interrupt","response_id":"r3","event_id":"stop"}`)
			f.send(f.client, `{"type":"response.interrupt","response_id":"unknown","event_id":"barrier"}`)
			if got := f.read(f.client, "error"); gjson.Get(got, "event_id").Str != "barrier" {
				t.Fatalf("successor interrupt rejected: %s", got)
			}
			if got := f.read(f.upstream, "response.interrupt"); gjson.Get(got, "response_id").Str != "r3" {
				t.Fatalf("interrupted the wrong response: %s", got)
			}
			f.forward(`{"type":"response.cancelled","response":{"id":"r3","status":"cancelled"}}`)
			f.checkTraffic(0, 3)
		})
	}
}

func TestResponsesWebsocketDeliveryFollowsReferenceWindow(t *testing.T) {
	var history responsesWebsocketConversation
	for i := 0; i <= websocketResponseWindow+1; i++ {
		history.advanceReferences("account", "m", true)
		history.model = "m"
		history.lastResponseID = fmt.Sprintf("r%d", i)
		history.lastDelivered = i != 2
	}
	for _, tc := range []struct {
		id               string
		owned, delivered bool
	}{
		{"r0", false, false}, {"r1", true, true}, {"r2", true, false}, {"unknown", false, false},
	} {
		if owned, delivered := history.responseReference(tc.id); owned != tc.owned || delivered != tc.delivered {
			t.Fatalf("%s owned=%t delivered=%t", tc.id, owned, delivered)
		}
	}
	for _, tc := range []struct {
		auth, model string
		reuse       bool
	}{{"account", "m", false}, {"other", "m", true}, {"account", "other", true}} {
		next := history
		next.advanceReferences(tc.auth, tc.model, tc.reuse)
		if _, delivered := next.responseReference("r1"); delivered || next.lastDelivered {
			t.Fatalf("delivery crossed route boundary %+v", tc)
		}
	}
	history.advanceReferences("account", "m", true)
	history.lastResponseID = "r4"
	history.advanceReferences("account", "m", true)
	history.lastResponseID = "fresh"
	if owned, delivered := history.responseReference("r4"); !owned || delivered {
		t.Fatal("a reused ID inherited an earlier delivery")
	}
}

func TestResponsesWebsocketSteerEarlierParentReplay(t *testing.T) {
	const parent = `{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":3}}}`
	f := newSteeringFixture(t, true, 3)
	f.forward(parent)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":"next"}`)
	f.read(f.upstream, "response.create")
	f.forward(`{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[],"usage":{"total_tokens":5}}}`)
	f.checkTraffic(0, 2)

	// Fork the earlier response. Its terminal may be replayed on either side
	// of the child's creation, but only the child can settle this admission.
	f.control(deliverySteer)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.send(f.upstream, parent)
	f.forward(`{"type":"response.created","response":{"id":"r3","previous_response_id":"r1"}}`)
	f.send(f.upstream, parent)
	f.send(f.upstream, `{"type":"response.completed","response":{"id":"r3","status":"completed","output":[],"usage":{"total_tokens":9}}}`)
	if got := f.read(f.client, "response.completed"); gjson.Get(got, "response.id").Str != "r3" {
		t.Fatalf("unexpected child terminal: %s", got)
	}
	f.checkTraffic(0, 3)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 3 || f.connections.Load() != 1 {
		t.Fatalf("usage records=%d connections=%d", len(f.stats.events), f.connections.Load())
	}
	for _, want := range []int64{3, 5, 9} {
		if got := <-f.stats.events; got.Failed || got.Detail.TotalTokens != want {
			t.Fatalf("tokens=%d failed=%t, want %d successful tokens", got.Detail.TotalTokens, got.Failed, want)
		}
	}
}
