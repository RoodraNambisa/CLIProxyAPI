package openai

import (
	"fmt"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestCodexSteeringReasoningEvidence(t *testing.T) {
	const initial = `{"type":"response.create","model":"gpt-5.4","input":[],"reasoning":{"effort":"low"}}`
	const control = `{"type":"response.steer","previous_response_id":"r1","client_metadata":{"client_request_id":"chosen"},"reasoning":{"effort":"medium"},"input":[{"type":"configuration_update","reasoning":{"effort":"high"}},{"type":"configuration_update","reasoning":{"effort":"disabled"}},{"type":"configuration_update","text":{"format":"plain"}},{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`
	const rejected = `{"type":"response.steer","previous_response_id":"r1","client_metadata":{"client_request_id":"rejected"},"input":[{"type":"configuration_update","reasoning":{"effort":"ultra"}}]}`
	for _, tc := range []struct {
		name                string
		idle, ack, withdraw bool
	}{
		{"active", false, true, false},
		{"idle", true, true, false},
		{"withdrawn sibling", false, true, true},
		{"active without ack", false, false, false},
		{"idle without ack", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringUsageFixture(t, true, 8, "raw", initial)
			if tc.idle {
				f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":3}}}`)
				f.checkTraffic(0, 1)
			}
			f.control(control)
			used := 2
			if tc.ack {
				f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
			}
			if tc.withdraw {
				f.control(rejected)
				used++
				f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r1"}}`)
				f.forward(`{"type":"response.steer.failed","steer":{"id":"s2","previous_response_id":"r1"}}`)
			}
			if !tc.idle {
				f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":3}}}`)
			}
			f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[],"usage":{"total_tokens":7}}}`)
			f.checkTraffic(0, used)
			f.send(f.client, `{"type":"response.create","previous_response_id":"r2","input":[]}`)
			f.read(f.upstream, "response.create")
			f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[],"usage":{"total_tokens":9}}}`)
			f.checkTraffic(0, used+1)
			f.closeAndWait()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.stats.events) != 3 || f.connections.Load() != 1 {
				t.Fatalf("records=%d connections=%d", len(f.stats.events), f.connections.Load())
			}
			first, next, follow := <-f.stats.events, <-f.stats.events, <-f.stats.events
			// The shared fixture advertises no model thinking support. Only
			// creates are normalized. The steer must reach the peer unchanged.
			if first.Execution.ClientEffort != usage.EffortLow || first.Execution.OutboundEffort != 0 ||
				first.Execution.Transform != usage.TransformRemoved || first.ReasoningEffort != "" ||
				first.Execution.ClientUpdate != 0 || first.Execution.RenewalRequested ||
				first.Detail.TotalTokens != 3 || next.Detail.TotalTokens != 7 || follow.Detail.TotalTokens != 9 {
				t.Fatalf("wrong opening or token accounting: %+v", first.Execution)
			}
			e := next.Execution
			if !tc.ack {
				if e.ClientEffort != 0 || e.ClientUpdate != 0 || e.OutboundEffort != 0 || e.OutboundUpdate != 0 || e.RenewalRequested || e.EffortSource != 0 || next.WorkMode != "" || follow.WorkMode != "" {
					t.Fatalf("unconfirmed steer leaked: %+v -> %+v", e, follow.Execution)
				}
				return
			}
			if next.ClientRequestID != "chosen" || next.UpstreamTransport != usage.TransportWebSocket || e.ClientEffort != usage.EffortMedium || e.ClientUpdate != usage.EffortDisabled || e.OutboundEffort != usage.EffortMedium || e.OutboundUpdate != usage.EffortDisabled || !e.RenewalRequested || e.EffortSource != usage.SourceUpdate || next.WorkMode != "persistent" || next.ReasoningEffort != "" {
				t.Fatalf("wrong successor id=%q mode=%q evidence=%+v", next.ClientRequestID, next.WorkMode, e)
			}
			if follow.Execution.EffortSource != usage.SourcePreviousResponse || follow.WorkMode != "persistent" || follow.Execution.ClientUpdate != 0 || follow.Execution.OutboundUpdate != 0 || follow.Execution.RenewalRequested {
				t.Fatalf("incorrect continuation: %+v", follow.Execution)
			}
		})
	}
}

func TestCodexSteeringReasoningRejectionIsolated(t *testing.T) {
	for _, local := range []bool{true, false} {
		t.Run(fmt.Sprintf("local=%v", local), func(t *testing.T) {
			f := newSteeringUsageFixture(t, true, 5, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
			used := 2
			if local {
				f.send(f.client, `{"type":"response.steer","previous_response_id":"wrong","reasoning":{"effort":"disabled"}}`)
				f.read(f.client, "error")
			} else {
				f.control(`{"type":"response.steer","previous_response_id":"r1","input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`)
				f.forward(`{"type":"response.steer.failed","steer":{"id":"s1","previous_response_id":"r1"}}`)
				used++
			}
			f.control(`{"type":"response.steer","previous_response_id":"r1","input":[{"type":"function_call","arguments":{"type":"configuration_update","reasoning":{"effort":"disabled"}}}],"reasoning":{"effort":"high"}}`)
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r1"}}`)
			f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
			f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
			f.checkTraffic(0, used)
			f.closeAndWait()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.stats.events) != 2 {
				t.Fatalf("records=%d", len(f.stats.events))
			}
			first, next := <-f.stats.events, <-f.stats.events
			if first.WorkMode != "" || next.WorkMode != "" || next.ReasoningEffort != "high" || next.Execution.ClientEffort != usage.EffortHigh || next.Execution.OutboundEffort != usage.EffortHigh || next.Execution.EffortSource != usage.SourceTopLevel || next.Execution.OutboundUpdate != 0 || next.Execution.ClientUpdate != 0 {
				t.Fatalf("rejected control polluted usage: %+v -> %+v", first.Execution, next.Execution)
			}
		})
	}
}

func TestCodexSteeringReasoningRenewalOnActiveParent(t *testing.T) {
	f := newSteeringUsageFixture(t, true, 5, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
	f.control(`{"type":"response.steer","previous_response_id":"r1","input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	f.forward(`{"type":"response.output_item.done","item":{"type":"reasoning_deadline","reason":"activated","deadline":"2030-01-01T00:00:00Z"}}`)
	f.control(`{"type":"response.steer","previous_response_id":"r2","input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r2"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r2","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
	// The acknowledgement bound the control to r2. The server may omit
	// previous_response_id on response.created for the successor.
	f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
	f.control(`{"type":"response.steer","previous_response_id":"r3","input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s3","previous_response_id":"r3"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r3","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
	f.forward(`{"type":"response.created","response":{"id":"r4"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r4","status":"completed","output":[]}}`)
	f.checkTraffic(0, 4)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 4 {
		t.Fatalf("got %d records", len(f.stats.events))
	}
	<-f.stats.events
	parent, renewed, changed := <-f.stats.events, <-f.stats.events, <-f.stats.events
	if parent.Execution.DeadlineAt != 1893456000 || parent.Execution.DeadlineReason != usage.DeadlineActivated || parent.Execution.RenewalRequested {
		t.Fatalf("wrong parent evidence: %+v", parent.Execution)
	}
	e := renewed.Execution
	if !e.RenewalRequested || e.EffortSource != usage.SourcePreviousResponse || e.OutboundUpdate != 0 || e.ClientUpdate != 0 || renewed.WorkMode != "persistent" || e.DeadlineAt != parent.Execution.DeadlineAt || e.DeadlineReason != usage.DeadlineInherited {
		t.Fatalf("lost accepted steer context: %+v", e)
	}
	if changed.ReasoningEffort != "high" || changed.WorkMode != "" || changed.Execution.EffortSource != usage.SourceUpdate || changed.Execution.DeadlineAt != 0 || changed.Execution.RenewalRequested {
		t.Fatalf("inherited over explicit selection: %+v", changed.Execution)
	}
}
