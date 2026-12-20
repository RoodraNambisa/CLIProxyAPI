package openai

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// The client may send an interrupt just as a response completes. The completed
// turn is already its acknowledgement. A new top-level error would instead be
// consumed by the next turn.
func TestResponsesLateInterruptDoesNotPoisonNextCreate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		steering bool
	}{{"ordinary", false}, {"steering", true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, tc.steering, 4)
			f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`)
			f.send(f.client, `{"type":"response.interrupt","response_id":"r1"}`)
			f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":[{"role":"user","content":"continue"}]}`)
			f.read(f.upstream, "response.create")
			f.forward(`{"type":"response.created","response":{"id":"r2","output":[]}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
			f.send(f.client, `{"type":"response.interrupt","response_id":"unknown","event_id":"unrelated"}`)
			if msg := f.read(f.client, "error"); gjson.Get(msg, "event_id").Str != "unrelated" {
				t.Fatal(msg)
			}
			f.checkTraffic(0, 2)
		})
	}
}

func TestResponsesDuplicateInterruptIsIdempotent(t *testing.T) {
	f := newSteeringFixture(t, true, 4)
	const stop = `{"type":"response.interrupt","response_id":"r1"}`
	f.control(stop)
	f.send(f.client, stop)
	// A deliberately unrelated control is a barrier for the duplicate.
	f.send(f.client, `{"type":"response.interrupt","response_id":"unknown","event_id":"unrelated"}`)
	if msg := f.read(f.client, "error"); gjson.Get(msg, "event_id").Str != "unrelated" {
		t.Fatalf("duplicate generated a second error: %s", msg)
	}
	f.forward(`{"type":"response.cancelled","response":{"id":"r1","status":"cancelled"}}`)
	f.checkTraffic(0, 1)
}

// Reproduce a read-ahead deterministically. The executor finished its turn,
// but the handler still owes the previous terminal to the client.
func TestResponsesControlDuringTerminalDelivery(t *testing.T) {
	for _, tc := range []struct {
		kind, payload string
		queue         bool
	}{
		{"response.interrupt", `{"type":"response.interrupt","response_id":"r1"}`, false},
		{"response.steer", `{"type":"response.steer","previous_response_id":"r1","input":"next"}`, true},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			cfg := steeringConfig(true, 4)
			manager := auth.NewManager(nil, nil, nil)
			t.Cleanup(manager.TrafficController().Close)
			h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager))
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", "/v1/responses", nil)
			turn := &core.WebsocketTurn{Steering: true}
			turn.Bind(core.WebsocketBinding{AuthID: "one", Model: "m"}, func([]byte) error { t.Fatal("control written on a finished turn"); return nil })
			socket := &responsesSocket{turn: turn, steering: true, activeID: "r1", live: h.BaseAPIHandler}
			turn.ObserveFrame("response.created", []byte(`{"type":"response.created","response":{"id":"r1"}}`))
			turn.ObserveFrame("response.completed", []byte(`{"type":"response.completed","response":{"id":"r1","status":"completed"}}`))
			turn.Detach()
			sink := &recordedResponsesWebsocketOutput{}
			writer := newResponsesWebsocketWriter(sink)
			local, err := socket.handle(c, h, writer, responsesWebsocketRequestMessage{epoch: 23, payload: []byte(tc.payload)}, false)
			if err != nil || local || len(sink.frames) != 0 {
				t.Fatalf("late control affected delivery: local=%t err=%v frames=%q", local, err, sink.frames)
			}
			if tc.queue {
				if len(socket.pending) != 1 || !socket.pending[0].afterCompletion || socket.pending[0].epoch != 23 || string(socket.pending[0].payload) != tc.payload || socket.pendingBytes != len(tc.payload) {
					t.Fatal("lost idle steer or input epoch")
				}
			} else if len(socket.pending) > 0 {
				t.Fatal("interrupt queued for another response")
			}
		})
	}
}
