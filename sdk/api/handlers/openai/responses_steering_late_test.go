package openai

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func TestCodexSteeringDuplicateParentTerminal(t *testing.T) {
	f := newSteeringUsageFixture(t, true, 4, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
	f.control(`{"type":"response.steer","previous_response_id":"r1","input":"go","client_metadata":{"client_request_id":"fresh"},"reasoning":{"effort":"high"}}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
	const first = `{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":1}}}`
	f.forward(first)
	f.send(f.upstream, first)
	f.forward(`{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`)
	f.send(f.upstream, first)
	f.send(f.upstream, `{"type":"response.completed","response":{"id":"r2","status":"completed","output":[],"usage":{"total_tokens":4}}}`)
	if id := gjson.Get(f.read(f.client, "response.completed"), "response.id").Str; id != "r2" {
		t.Fatalf("received terminal for %q instead of r2", id)
	}
	f.checkTraffic(0, 2)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 2 {
		t.Fatalf("records=%d", len(f.stats.events))
	}
	parent, next := <-f.stats.events, <-f.stats.events
	if parent.Detail.TotalTokens != 1 || next.Detail.TotalTokens != 4 || next.ClientRequestID != "fresh" || next.Execution.Attempts != 1 {
		t.Fatalf("parent tokens=%d, successor id=%q tokens=%d attempts=%d", parent.Detail.TotalTokens, next.ClientRequestID, next.Detail.TotalTokens, next.Execution.Attempts)
	}
}

func TestCodexSteeringFirstReceiptAfterCreation(t *testing.T) {
	const first = `{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":1}}}`
	const control = `{"type":"response.steer","previous_response_id":"r1","input":"go","client_metadata":{"client_request_id":"submitted"},"reasoning":{"effort":"high"}}`
	const accepted = `{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`
	for _, mode := range []string{"active", "idle", "failed", "missing parent"} {
		t.Run(mode, func(t *testing.T) {
			f := newSteeringUsageFixture(t, true, 4, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
			if mode == "idle" {
				f.forward(first)
				f.checkTraffic(0, 1)
				f.control(control)
			} else {
				f.control(control)
				f.forward(first)
			}
			f.forward(`{"type":"response.created","response":{"id":"r2","previous_response_id":"r1","model":"synthetic-model","reasoning":{"effort":"medium"}}}`)
			f.forward(`{"type":"response.output_text.delta","delta":"fixture"}`)
			switch mode {
			case "failed":
				f.forward(`{"type":"response.steer.failed","steer":{"id":"s1","previous_response_id":"r1"}}`)
				f.forward(accepted)
			case "missing parent":
				f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1"}}`)
			default:
				f.forward(accepted)
				f.forward(accepted)
			}
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[],"usage":{"total_tokens":4}}}`)
			f.checkTraffic(0, 2)
			f.closeAndWait()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.stats.events) != 2 || f.connections.Load() != 1 {
				t.Fatalf("records=%d sockets=%d", len(f.stats.events), f.connections.Load())
			}
			parent, next := <-f.stats.events, <-f.stats.events
			e := next.Execution
			if parent.Detail.TotalTokens != 1 || next.Detail.TotalTokens != 4 || next.ClientRequestID != "submitted" ||
				next.ResponseModel != "synthetic-model" || e.ResponseEffort != usage.EffortMedium || next.TTFT <= 0 || next.AttemptDetails != nil {
				t.Fatalf("lost successor evidence: id=%q model=%q tokens=%d ttft=%v execution=%+v", next.ClientRequestID, next.ResponseModel, next.Detail.TotalTokens, next.TTFT, e)
			}
			if mode == "failed" || mode == "missing parent" {
				if e.Attempts != 0 || e.ClientEffort != 0 || next.ReasoningEffort != "" || next.PreviousEffort != 0 {
					t.Fatalf("unconfirmed receipt promoted: %+v", e)
				}
			} else if e.Attempts != 1 || e.CredentialSwitches != 0 || !next.UpstreamCommitted || next.AuthRequestSlotConsumed != (mode == "idle") ||
				e.ClientEffort != usage.EffortHigh || e.OutboundEffort != usage.EffortHigh || next.ReasoningEffort != "high" {
				t.Fatalf("wrong late acceptance, slot=%t execution=%+v", next.AuthRequestSlotConsumed, e)
			}
		})
	}
}

func TestCodexSteeringLateReceiptWithNextSteer(t *testing.T) {
	f := newSteeringUsageFixture(t, true, 6, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
	f.control(`{"type":"response.steer","previous_response_id":"r1","input":"one","reasoning":{"effort":"low"}}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	f.control(`{"type":"response.steer","previous_response_id":"r2","input":"two","client_metadata":{"client_request_id":"late"},"reasoning":{"effort":"high"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r2","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
	f.forward(`{"type":"response.created","response":{"id":"r3","previous_response_id":"r2"}}`)
	f.control(`{"type":"response.steer","previous_response_id":"r3","input":"three","client_metadata":{"client_request_id":"fresh"}}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s3","previous_response_id":"r3"}}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r2"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r3","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
	f.forward(`{"type":"response.created","response":{"id":"r4","previous_response_id":"r3"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r4","status":"completed","output":[]}}`)
	f.checkTraffic(0, 4)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 4 {
		t.Fatalf("records=%d", len(f.stats.events))
	}
	<-f.stats.events
	parent, late, fresh := <-f.stats.events, <-f.stats.events, <-f.stats.events
	if parent.ReasoningEffort != "low" || late.ClientRequestID != "late" || late.ReasoningEffort != "high" || late.PreviousEffort != usage.EffortLow || late.Execution.Attempts != 1 {
		t.Fatalf("wrong late confirmation: id=%q previous=%v execution=%+v", late.ClientRequestID, late.PreviousEffort, late.Execution)
	}
	if fresh.ClientRequestID != "fresh" || fresh.ReasoningEffort != "" || fresh.PreviousEffort != usage.EffortHigh || fresh.Execution.Attempts != 1 {
		t.Fatalf("wrong next confirmation: id=%q previous=%v execution=%+v", fresh.ClientRequestID, fresh.PreviousEffort, fresh.Execution)
	}
}
