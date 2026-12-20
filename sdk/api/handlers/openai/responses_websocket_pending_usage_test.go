package openai

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

const pendingChildMetadata = `{"type":"response.in_progress","sequence_number":1,"response":{"id":"r2","previous_response_id":"r1","status":"in_progress","model":"served-child","service_tier":"priority","reasoning":{"effort":"high"},"usage":{"input_tokens":900,"total_tokens":900}}}`

func TestResponsesWebsocketPendingUsage(t *testing.T) {
	const (
		parentDone = `{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":3}}}`
		childDelta = `{"type":"response.output_text.delta","response_id":"r2","delta":"first"}`
		disabled   = `{"type":"response.in_progress","response":{"id":"r2","reasoning":{"effort":"disabled"}}}`
		named      = `{"type":"response.created","response":{"id":"r2","previous_response_id":"r1","model":"confirmed"}}`
		final      = `{"type":"response.completed","response":{"id":"r2","status":"completed","service_tier":"default","reasoning":{"effort":"low"},"output":[],"usage":{"total_tokens":7}}}`
		foreign    = `{"type":"response.in_progress","response":{"id":"other","model":"foreign","service_tier":"priority","reasoning":{"effort":"high"}}}`
		topLevel   = `{"type":"response.in_progress","sequence_number":2,"model":"served-top","service_tier":"flex","response":{"id":"r2","reasoning":{"effort":"high"}}}`
		alias      = `{"type":"response.queued","sequence_number":1,"response":{"id":"r2","modelVersion":"served-version","usage":{"total_tokens":999,"service_tier":"priority"}}}`
		delta      = `{"type":"response.output_text.delta","response_id":"r2","sequence_number":3,"output_index":0,"model":"served-delta","service_tier":"default","delta":"text"}`
		mirrored   = `{"type":"response.in_progress","previous_response_id":"r1","response":{"id":"r2","previous_response_id":"r1","model":"served-child","service_tier":"priority","reasoning":{"effort":"high"}}}`
		confirmed  = `{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"},"previous_response_id":"r1"}`
		first      = `{"type":"response.created","response_id":"r2","response":{"previous_response_id":"r1","model":"served-child","service_tier":"priority","reasoning":{"effort":"high"}}}`
		flat       = `{"type":"response.created","response_id":"r2","previous_response_id":"r1","model":"served-child","service_tier":"priority"}`
		explicit   = `{"type":"response.created","previous_response_id":"r1","response":{"id":"r2","previous_response_id":"r1","reasoning":{"effort":"medium"}}}`
		mirrorDone = `{"type":"response.completed","previous_response_id":"r1","response":{"id":"r2","previous_response_id":"r1","status":"completed","reasoning":{"effort":"medium"},"output":[],"usage":{"total_tokens":7}}}`
		wrong      = `{"type":"response.created","response_id":"r2","response":{"previous_response_id":"other","model":"foreign","service_tier":"priority","reasoning":{"effort":"high"}}}`
	)
	for _, tc := range []struct {
		name                         string
		idle                         bool
		metadata, creation, terminal string
		model, tier                  string
		effort                       usage.Effort
	}{
		{"active", false, pendingChildMetadata, delayedChild, delayedDone, "served-child", "priority", usage.EffortHigh},
		{"idle", true, pendingChildMetadata, delayedChild, delayedDone, "served-child", "priority", usage.EffortHigh},
		{"mirrored metadata parent", true, mirrored, delayedChild, delayedDone, "served-child", "priority", usage.EffortHigh},
		{"mirrored confirming parent", true, pendingChildMetadata, confirmed, delayedDone, "served-child", "priority", usage.EffortHigh},
		{"first event ID", true, first, delayedChild, delayedDone, "served-child", "priority", usage.EffortHigh},
		{"first event terminal confirmation", false, first, "", delayedDone, "served-child", "priority", usage.EffortHigh},
		{"flat child", true, flat, delayedChild, delayedDone, "served-child", "priority", usage.EffortUnset},
		{"flat terminal confirmation", false, flat, "", delayedDone, "served-child", "priority", usage.EffortUnset},
		{"mirrored formal effort", true, disabled, explicit, delayedDone, "", "", usage.EffortMedium},
		{"mirrored terminal effort", false, first, "", mirrorDone, "served-child", "priority", usage.EffortMedium},
		{"foreign first event", true, wrong, delayedChild, delayedDone, "", "", usage.EffortUnset},
		{"top level", true, topLevel, delayedChild, delayedDone, "served-top", "flex", usage.EffortHigh},
		{"version alias", false, alias, delayedChild, delayedDone, "served-version", "priority", usage.EffortUnset},
		{"delta", true, delta, delayedChild, delayedDone, "served-delta", "default", usage.EffortUnset},
		{"terminal confirms", false, pendingChildMetadata, "", delayedDone, "served-child", "priority", usage.EffortHigh},
		{"disabled effort", false, disabled, delayedChild, delayedDone, "", "", usage.EffortDisabled},
		{"formal effort clears protocol", true, disabled, delayedChild, final, "", "default", usage.EffortLow},
		{"official fields win", true, pendingChildMetadata, named, final, "confirmed", "default", usage.EffortLow},
		{"different child", false, foreign, delayedChild, delayedDone, "", "", usage.EffortUnset},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringUsageFixture(t, true, 2, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
			if tc.idle {
				f.forward(parentDone)
				f.checkTraffic(0, 1)
			}
			f.control(`{"type":"response.steer","previous_response_id":"r1","input":"go","client_metadata":{"client_request_id":"child"}}`)
			f.forward(delayedACK)
			if !tc.idle {
				f.forward(delayedParent)
			}
			if tc.metadata != first && tc.metadata != flat {
				f.forward(delayedStart)
			}
			f.forward(tc.metadata)
			if tc.metadata == wrong {
				f.forward(delayedStart)
			}
			f.forward(childDelta)
			// Old frames cannot select a reporter or overwrite the child's facts.
			f.send(f.upstream, `{"type":"response.in_progress","response":{"id":"r1","model":"parent","service_tier":"default","reasoning":{"effort":"low"}}}`)
			f.send(f.upstream, parentDone)
			if tc.creation != "" {
				f.forward(tc.creation)
				// A delayed metadata frame is not a new creation. It must not
				// replace the confirmed child's evidence even if forwarded.
				f.forward(`{"type":"response.in_progress","response":{"id":"r1","model":"old-model","service_tier":"old-tier","reasoning":{"effort":"medium"},"usage":{"total_tokens":901}}}`)
				f.forward(`{"type":"response.output_text.delta","response_id":"r1","model":"old-delta","service_tier":"old-tier","delta":"late"}`)
				f.send(f.upstream, parentDone)
			}
			f.forward(tc.terminal)
			f.checkTraffic(0, 2)
			f.closeAndWait()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.stats.events) != 2 {
				t.Fatalf("expected only parent and child records, got %d", len(f.stats.events))
			}
			parent, child := <-f.stats.events, <-f.stats.events
			if parent.Detail.TotalTokens != 3 || child.Detail.TotalTokens != 7 || child.Detail.InputTokens != 0 ||
				child.Failed || child.Execution.Status != usage.StatusCompleted || child.ClientRequestID != "child" {
				t.Fatalf("wrong settlement: parent=%d child=%d input=%d status=%v", parent.Detail.TotalTokens, child.Detail.TotalTokens, child.Detail.InputTokens, child.Execution.Status)
			}
			if child.ResponseModel != tc.model || child.ResponseServiceTier != tc.tier || child.Execution.ResponseEffort != tc.effort {
				t.Fatalf("child metadata = %q/%q/%v, want %q/%q/%v", child.ResponseModel, child.ResponseServiceTier, child.Execution.ResponseEffort, tc.model, tc.tier, tc.effort)
			}
			wantProtocol := usage.PersistentUnset
			if tc.effort == usage.EffortDisabled {
				wantProtocol = usage.PersistentCodex
			}
			if child.Persistent.Response != wantProtocol || child.Execution.DeadlineAt != 0 || child.Execution.ResponsePersistent {
				t.Fatalf("unexpected child protocol or deadline: %+v %+v", child.Persistent, child.Execution)
			}
		})
	}
}

func TestResponsesWebsocketPendingUsageRejected(t *testing.T) {
	f := newSteeringUsageFixture(t, true, 3, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
	f.control(deliverySteer)
	f.forward(deliveryCompleted)
	f.forward(delayedStart)
	f.forward(pendingChildMetadata)
	f.forward(`{"type":"response.steer.failed","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.checkTraffic(0, 2)

	// A later, independent request can use the same ID without inheriting
	// anything from the rejected control.
	f.sendFreshCreate()
	f.forward(delayedChild)
	f.forward(delayedDone)
	f.checkTraffic(0, 3)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 2 {
		t.Fatalf("rejected control created a usage record, count=%d", len(f.stats.events))
	}
	<-f.stats.events
	next := <-f.stats.events
	if next.ResponseModel != "" || next.ResponseServiceTier != "" || next.Execution.ResponseEffort != usage.EffortUnset || next.Detail.TotalTokens != 7 {
		t.Fatal("rejected metadata reached a later request")
	}
}
