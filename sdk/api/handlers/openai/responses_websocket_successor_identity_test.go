package openai

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func TestResponsesWebsocketReplayAfterChildCreation(t *testing.T) {
	const first = `{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":3}}}`
	f := newSteeringFixture(t, true, 3)
	defer f.manager.TrafficController().Close()
	f.control(deliverySteer)
	f.forward(delayedACK)
	f.forward(first)
	f.send(f.upstream, first)
	f.forward(delayedChild)
	// A replay cannot end the newly opened child. The same anonymous
	// payload is valid again when that child receives its own steer.
	f.send(f.upstream, first)
	f.send(f.upstream, delayedParent)
	f.forward(`{"type":"response.output_text.delta","response_id":"r2","delta":"second"}`)
	f.control(`{"type":"response.steer","previous_response_id":"r2","input":"again"}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r2"}}`)
	f.forward(first)
	f.forward(`{"type":"response.created","response":{"id":"r3","previous_response_id":"r2"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[],"usage":{"total_tokens":7}}}`)
	f.checkTraffic(0, 3)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 3 {
		t.Fatalf("want three usage records, got %d", len(f.stats.events))
	}
	for _, tokens := range []int64{3, 3, 7} {
		if row := <-f.stats.events; row.Failed || row.Detail.TotalTokens != tokens {
			t.Fatalf("failed=%v tokens=%d, want %d", row.Failed, row.Detail.TotalTokens, tokens)
		}
	}
}

func TestResponsesWebsocketChildExplicitParent(t *testing.T) {
	const parentDone = `{"type":"response.incomplete","response":{"id":"r2","status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":5}}}`
	const oldCreate = `{"type":"response.created","response":{"id":"r1"}}`
	const unnamed = `{"type":"response.created","response":{"previous_response_id":"r2"}}`
	const item = `{"type":"response.output_item.done","response_id":"r3","output_index":0,"item":{"type":"message","id":"first"}}`
	const reused = `{"type":"response.created","response":{"id":"r1","previous_response_id":"r2"}}`
	const reusedDelta = `{"type":"response.output_text.delta","response_id":"r1","previous_response_id":"r2","delta":"first"}`
	const reusedItem = `{"type":"response.output_item.done","response_id":"r1","previous_response_id":"r2","output_index":0,"item":{"type":"message","id":"first"}}`
	const firstItem = `{"type":"response.output_item.added","response_id":"r1","previous_response_id":"r2","output_index":0,"item":{"type":"message","id":"first"}}`
	const nextDelta = `{"type":"response.output_text.delta","response_id":"r1","item_id":"first","delta":"text"}`
	const nextDone = `{"type":"response.output_item.done","response_id":"r1","output_index":0,"item":{"type":"message","id":"first"}}`
	for _, tc := range []struct {
		name, id string
		frames   []string
		itemID   string
	}{
		{"replay_after_output", "r3", []string{unnamed, item, oldCreate}, "first"},
		{"replay_before_terminal", "r3", []string{unnamed, oldCreate}, ""},
		{"explicit_reuse", "r1", []string{reused}, ""},
		{"reuse_delayed_creation", "r1", []string{unnamed, reusedDelta, reusedItem, reused}, "first"},
		{"reuse_identified_at_end", "r1", []string{unnamed, reusedDelta, reusedItem}, "first"},
		{"parent_on_first_item_only", "r1", []string{unnamed, firstItem, nextDelta, nextDone, reused}, "first"},
		{"parent_on_first_item_terminal", "r1", []string{unnamed, firstItem, nextDelta, nextDone}, "first"},
		{"terminal_overrides_hint", "r1", []string{unnamed, item}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringUsageFixture(t, true, 3, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
			defer f.manager.TrafficController().Close()
			f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":3}}}`)
			f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":"second"}`)
			f.read(f.upstream, "response.create")
			f.forward(delayedChild)
			f.control(`{"type":"response.steer","previous_response_id":"r2","input":"next","client_metadata":{"client_request_id":"child"}}`)
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r2"}}`)
			f.forward(parentDone)
			for _, frame := range tc.frames {
				f.forward(frame)
			}
			if tc.id == "r1" {
				// An explicit stale parent must not settle a new child even if
				// this upstream reuses response IDs across turns.
				f.send(f.upstream, `{"type":"response.completed","response":{"id":"r1","previous_response_id":"earlier","status":"completed","output":[],"usage":{"total_tokens":99}}}`)
			}
			f.send(f.upstream, `{"type":"response.completed","response":{"id":"`+tc.id+`","previous_response_id":"r2","status":"completed","output":[],"usage":{"total_tokens":7}}}`)
			// A receipt is a deterministic barrier if the terminal was lost.
			f.send(f.upstream, `{"type":"response.steer.pending","steer":{"id":"stale","previous_response_id":"foreign"}}`)
			last := gjson.Parse(f.read(f.client, "response.completed"))
			if last.Get("response.id").Str != tc.id || last.Get("response.output.0.id").Str != tc.itemID {
				t.Fatalf("wrong child output: %s", last.Raw)
			}
			f.checkTraffic(0, 3)
			f.closeAndWait()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.stats.events) != 3 {
				t.Fatalf("want three usage records, got %d", len(f.stats.events))
			}
			for i, tokens := range []int64{3, 5, 7} {
				row := <-f.stats.events
				if row.Failed || row.Detail.TotalTokens != tokens || i == 2 && row.ClientRequestID != "child" {
					t.Fatalf("usage[%d] failed=%v tokens=%d", i, row.Failed, row.Detail.TotalTokens)
				}
			}
		})
	}
}
