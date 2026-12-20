package openai

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

func TestResponsesControlSettledInterruptAcrossModels(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/v1/responses", nil)
	socket := &responsesSocket{model: "new", activeID: "a"}
	socket.recordTerminal("a", true)
	socket.activeID = "b"
	sink := &recordedResponsesWebsocketOutput{}
	writer := newResponsesWebsocketWriter(sink)
	send := func(raw string) {
		t.Helper()
		local, err := socket.handle(c, nil, writer, responsesWebsocketRequestMessage{payload: []byte(raw)}, false)
		if err != nil || local || socket.activeID != "b" {
			t.Fatal("late interrupt affected the new model's turn")
		}
	}
	send(`{"type":"response.interrupt","response_id":"a","model":"old"}`)
	if len(sink.frames) != 0 {
		t.Fatal("the previous model's interrupt was rejected")
	}
	send(`{"type":"response.interrupt","response_id":"b","model":"old"}`)
	if len(sink.frames) != 1 {
		t.Fatal("an active control was allowed to change model")
	}
}

func TestResponsesControlRepeatedParentAfterReadmission(t *testing.T) {
	const parent = `{"type":"response.completed","response":{"id":"r1","status":"completed","usage":{"total_tokens":3},"output":[]}}`
	const next = `{"type":"response.completed","response":{"id":"r2","status":"completed","usage":{"total_tokens":9},"output":[]}}`
	for _, when := range []string{"before", "after"} {
		t.Run(when, func(t *testing.T) {
			f := newSteeringFixture(t, true, 5)
			defer f.closeAndWait()
			f.raceSteerWithTerminal(deliverySteer, parent, 1)
			f.read(f.client, "response.completed")
			if f.read(f.upstream, "response.steer") != deliverySteer {
				t.Fatal("unexpected control")
			}
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
			if when == "before" {
				f.send(f.upstream, parent)
			}
			f.forward(`{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`)
			if when == "after" {
				f.send(f.upstream, parent)
			}
			f.send(f.upstream, next)
			if gjson.Get(f.read(f.client, "response.completed"), "response.id").Str != "r2" {
				t.Fatal("parent terminal reached the successor")
			}
			for _, want := range []int64{3, 9} {
				select {
				case record := <-f.stats.events:
					if record.Failed || record.Detail.TotalTokens != want {
						t.Fatalf("expected %d tokens, got %d", want, record.Detail.TotalTokens)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("missing usage")
				}
			}
		})
	}
}

func TestResponsesControlCreatedMustBelongToInitialSteer(t *testing.T) {
	for _, tc := range []struct {
		name, payload string
		wantEvent     bool
	}{
		{"duplicate", `{"type":"response.created","response":{"id":"r1"}}`, true},
		{"foreign", `{"type":"response.created","response":{"id":"other","previous_response_id":"foreign"}}`, true},
		{"missing", `{"type":"response.created","response":{}}`, true},
		{"child", `{"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}}`, false},
		{"implicit", `{"type":"response.created","response":{"id":"r2"}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSteeringFixture(t, true, 5)
			defer f.closeAndWait()
			f.raceSteerWithTerminal(deliverySteer, deliveryCompleted, 1)
			f.read(f.client, "response.completed")
			f.read(f.upstream, "response.steer")
			f.forward(tc.payload)
			f.send(f.upstream, `{"type":"response.failed","response":{"status":"failed","error":{"code":"invalid_request_error","message":"fixture"}}}`)
			reply := f.read(f.client, "error")
			if (gjson.Get(reply, "event_id").Str == "late") != tc.wantEvent {
				t.Fatal("wrong failure correlation for initial steer")
			}
		})
	}
}
