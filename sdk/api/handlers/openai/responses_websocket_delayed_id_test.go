package openai

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

const (
	delayedParent = `{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":3}}}`
	delayedStart  = `{"type":"response.created","response":{"previous_response_id":"r1"}}`
	delayedACK    = `{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`
	delayedChild  = `{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`
	delayedDone   = `{"type":"response.completed","response":{"id":"r2","status":"completed","output":[],"usage":{"total_tokens":7}}}`
)

func TestResponsesWebsocketDelayedChildID(t *testing.T) {
	for _, tc := range []struct {
		name, start, child string
		lateACK            bool
	}{
		{"matching parent", delayedStart, delayedChild, false},
		{"implicit parent and late receipt", `{"type":"response.created","response":{}}`, `{"type":"response.created","response":{"id":"r2"}}`, true},
		{"first named on terminal", delayedStart, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringUsageFixture(t, true, 2, "raw", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
			f.control(`{"type":"response.steer","previous_response_id":"r1","input":"go","client_metadata":{"client_request_id":"child"}}`)
			if !tc.lateACK {
				f.forward(delayedACK)
			}
			f.forward(delayedParent)
			f.forward(tc.start)
			// Neither a bare delta nor one carrying a response_id can claim
			// control. Both must reach the peer before the named creation.
			f.forward(`{"type":"response.output_text.delta","delta":"unlabelled"}`)
			f.forward(`{"type":"response.output_text.delta","response_id":"r2","delta":"first"}`)
			f.send(f.client, `{"type":"response.interrupt","response_id":"r2","event_id":"early"}`)
			if got := f.read(f.client, "error"); gjson.Get(got, "event_id").Str != "early" {
				t.Fatalf("provisional body authorized a control: %s", got)
			}
			f.forward(`{"type":"response.output_item.done","response_id":"r2","output_index":0,"item":{"type":"message","id":"first"}}`)
			// Neither a replay nor a conflicting or unnamed terminal can claim the child.
			f.send(f.upstream, delayedParent)
			f.send(f.upstream, `{"type":"response.completed","response":{"id":"other","status":"completed","usage":{"total_tokens":80}}}`)
			f.send(f.upstream, `{"type":"response.completed","response":{"status":"completed","usage":{"total_tokens":90}}}`)
			if tc.child != "" {
				f.forward(tc.child)
			}
			if tc.lateACK {
				f.forward(delayedACK)
			}
			f.send(f.upstream, delayedDone)
			got := gjson.Parse(f.read(f.client, "response.completed"))
			if got.Get("response.id").Str != "r2" || got.Get("response.output.0.id").Str != "first" {
				t.Fatalf("wrong child or missing early item: %s", got.Raw)
			}
			f.checkTraffic(0, 2)
			f.closeAndWait()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.stats.events) != 2 {
				t.Fatalf("got %d usage records", len(f.stats.events))
			}
			parent, child := <-f.stats.events, <-f.stats.events
			if parent.Detail.TotalTokens != 3 || child.Detail.TotalTokens != 7 || child.Failed ||
				child.ClientRequestID != "child" || child.Execution.Attempts != 1 || child.AuthRequestSlotConsumed {
				t.Fatalf("wrong usage: parent=%d child=%d attempts=%d", parent.Detail.TotalTokens, child.Detail.TotalTokens, child.Execution.Attempts)
			}
		})
	}
}

func TestResponsesWebsocketDelayedChildRejected(t *testing.T) {
	f := newSteeringFixture(t, true, 3)
	defer f.closeAndWait()
	f.control(deliverySteer)
	f.forward(deliveryCompleted)
	f.forward(delayedStart)
	f.forward(`{"type":"response.output_item.done","response_id":"r2","item":{"type":"message","id":"unconfirmed"}}`)
	f.forward(`{"type":"response.steer.failed","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.checkTraffic(0, 2)
	f.send(f.client, `{"type":"response.append","input":[{"role":"user","content":"next"}]}`)
	if got := f.read(f.upstream, "response.create"); gjson.Get(got, "previous_response_id").Str != "r1" {
		t.Fatalf("rejected control replaced the parent: %s", got)
	}
	f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[]}}`)
}

func TestResponsesWebsocketDelayedIdleChildIsolation(t *testing.T) {
	f := newSteeringFixture(t, true, 2)
	defer f.closeAndWait()
	f.forward(deliveryCompleted)
	f.control(deliverySteer)
	f.forward(`{"type":"response.created","response":{"previous_response_id":"foreign"}}`)
	f.send(f.upstream, `{"type":"response.output_text.delta","response_id":"wrong","delta":"foreign"}`)
	f.send(f.upstream, `{"type":"response.completed","response":{"id":"wrong","status":"completed"}}`)
	f.forward(`{"type":"response.created","response":{"id":"r1"}}`)
	f.send(f.upstream, `{"type":"response.output_text.delta","delta":"replayed"}`)
	f.forward(delayedStart)
	f.send(f.upstream, `{"type":"response.output_text.delta","response_id":"r1","delta":"parent"}`)
	f.send(f.upstream, `{"type":"response.output_text.delta","response_id":"r2","delta":"first"}`)
	if got := f.read(f.client, "response.output_text.delta"); gjson.Get(got, "delta").Str != "first" {
		t.Fatalf("crossed response bodies: %s", got)
	}
	f.send(f.upstream, `{"type":"response.output_text.delta","response_id":"other","delta":"conflict"}`)
	f.forward(`{"type":"response.steer.pending","steer":{"id":"stale","previous_response_id":"other"}}`)
	f.send(f.upstream, `{"type":"response.failed","response":{"status":"failed","error":{"code":"invalid_request_error","message":"fixture"}}}`)
	if got := f.read(f.client, "error"); gjson.Get(got, "event_id").Str != "late" {
		t.Fatalf("unconfirmed child cleared the control ID: %s", got)
	}
	f.checkTraffic(0, 2)
}

func TestResponsesWebsocketDelayedChildMissingTerminal(t *testing.T) {
	cfg := steeringConfig(true, 2)
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, nil))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	tools := newResponsesWebsocketToolCacheTurn(newWebsocketToolPairState())
	tools.socket = &responsesSocket{steering: true, turn: &core.WebsocketTurn{Steering: true}}
	data := make(chan []byte, 1)
	data <- []byte(`{"type":"response.created","response":{"id":"r1"}}` + "\n" + deliveryCompleted + "\n" + delayedStart + "\n" + delayedChild + "\n" +
		`{"type":"response.steer.failed","steer":{"id":"stale","previous_response_id":"other"}}`)
	close(data)
	out := &recordedResponsesWebsocketOutput{}
	_, msg, err := h.forwardResponsesWebsocket(c, out, func(...any) {}, data, nil, nil, "delayed", nil, tools)
	if err != nil || msg == nil || msg.StatusCode != http.StatusRequestTimeout || tools.succeeded {
		t.Fatalf("expected 408 for missing child terminal, msg=%v err=%v", msg, err)
	}
}

func TestResponsesWebsocketDelayedChildReplayAcrossTurns(t *testing.T) {
	const first = `{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":3}}}`
	const parent = `{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":5}}}`
	f := newSteeringFixture(t, true, 3)
	f.forward(first)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":"second"}`)
	f.read(f.upstream, "response.create")
	f.forward(delayedChild)
	f.control(`{"type":"response.steer","previous_response_id":"r2","input":"next"}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s2","previous_response_id":"r2"}}`)
	f.forward(parent)
	f.forward(`{"type":"response.created","response":{"previous_response_id":"r2"}}`)
	f.send(f.upstream, `{"type":"response.metadata","response_id":"r1"}`)
	f.send(f.upstream, `{"type":"response.output_text.delta","response_id":"r1","delta":"replayed"}`)
	f.send(f.upstream, first)
	f.send(f.upstream, parent)
	// Unknown metadata must not select a child or suppress its first delta.
	f.send(f.upstream, `{"type":"response.metadata","response_id":"unrelated"}`)
	f.forward(`{"type":"response.output_text.delta","response_id":"r3","delta":"first"}`)
	f.forward(`{"type":"response.created","response":{"id":"r3","previous_response_id":"r2"}}`)
	f.send(f.upstream, first)
	f.send(f.upstream, `{"type":"response.completed","response":{"id":"r3","status":"completed","output":[],"usage":{"total_tokens":7}}}`)
	if got := f.read(f.client, "response.completed"); gjson.Get(got, "response.id").Str != "r3" {
		t.Fatalf("wrong terminal: %s", got)
	}
	f.checkTraffic(0, 3)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 3 {
		t.Fatalf("usage count=%d", len(f.stats.events))
	}
	for _, want := range []int64{3, 5, 7} {
		if got := <-f.stats.events; got.Failed || got.Detail.TotalTokens != want {
			t.Fatalf("tokens=%d failed=%t, want %d", got.Detail.TotalTokens, got.Failed, want)
		}
	}
}

func TestResponsesWebsocketDelayedChildOverridesBodyHint(t *testing.T) {
	f := newSteeringFixture(t, true, 2)
	f.control(deliverySteer)
	f.forward(delayedParent)
	f.forward(delayedStart)
	f.forward(`{"type":"response.output_item.done","response_id":"hint","output_index":0,"item":{"type":"message","id":"wrong"}}`)
	f.forward(delayedChild)
	f.forward(delayedACK)
	f.send(f.upstream, `{"type":"response.completed","response":{"id":"hint","status":"completed","usage":{"total_tokens":99}}}`)
	f.control(`{"type":"response.interrupt","response_id":"r2"}`)
	// Once the child is named, its peer may omit the terminal ID.
	f.send(f.upstream, `{"type":"response.completed","response":{"status":"completed","output":[],"usage":{"total_tokens":7}}}`)
	if got := f.read(f.client, "response.completed"); gjson.Get(got, "response.usage.total_tokens").Int() != 7 || gjson.Get(got, "response.output.#").Int() != 0 {
		t.Fatalf("conflicting body leaked into the child: %s", got)
	}
	f.checkTraffic(0, 2)
	f.closeAndWait()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.stats.events) != 2 || (<-f.stats.events).Detail.TotalTokens != 3 || (<-f.stats.events).Detail.TotalTokens != 7 {
		t.Fatal("a conflicting terminal was billed")
	}
}

func TestResponsesWebsocketAnonymousSteerPreservesErrors(t *testing.T) {
	const parent = `{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"steered"}}}`
	for _, tc := range []struct {
		name, fields string
		status       int64
	}{
		{"quota", `"status":429`, 429},
		{"server", `"body":{"status_code":503}`, 503},
		{"error", `"error":{"code":"invalid_request_error","message":"fixture"}`, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, 2)
			defer f.closeAndWait()
			f.control(deliverySteer)
			f.forward(delayedACK)
			f.forward(parent)
			f.forward(delayedStart)
			f.send(f.upstream, parent)
			f.send(f.upstream, `{`+tc.fields+`,`+parent[1:])
			if got := f.read(f.client, "error"); gjson.Get(got, "status").Int() != tc.status {
				t.Fatalf("expected %d, got %s", tc.status, got)
			}
		})
	}
}
