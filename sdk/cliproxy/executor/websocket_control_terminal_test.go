package executor

import (
	"errors"
	"testing"
)

func TestWebsocketTurnTerminalEvidenceExpiresOnRebind(t *testing.T) {
	const stop = `{"type":"response.interrupt","response_id":"first"}`
	const steer = `{"type":"response.steer","previous_response_id":"first"}`
	for _, tc := range []struct {
		kind     string
		status   string
		canSteer bool
	}{
		{"response.completed", "completed", true},
		{"response.done", "failed", false},
		{"response.incomplete", "incomplete", false},
		{"response.failed", "failed", false},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			turn := &WebsocketTurn{Steering: true}
			admissions, writes := 0, 0
			write := func([]byte) error { writes++; return nil }
			allow := func(WebsocketBinding, bool) error { admissions++; return nil }
			turn.Bind(WebsocketBinding{AuthID: "original"}, write)
			turn.Observe("response.created", []byte(`{"response":{"id":"first"}}`))
			turn.Observe(tc.kind, []byte(`{"response":{"id":"first","status":"`+tc.status+`"}}`))
			turn.Detach()
			check := func(raw string, expected WebsocketControlAction) {
				t.Helper()
				got, err := turn.SubmitControl([]byte(raw), allow, CorrelationIDs{})
				wantErr := expected == WebsocketControlRejected
				if got != expected || (wantErr && !errors.Is(err, ErrNoActiveResponse)) || (!wantErr && err != nil) {
					t.Fatalf("action %v, error %v, expected %v", got, err, expected)
				}
			}
			if !turn.ObservedTerminal("first") || turn.ObservedTerminal("unknown") {
				t.Fatal("lost or misattributed the delivered turn during detach")
			}
			check(stop, WebsocketInterruptSettled)
			if tc.canSteer {
				check(steer, WebsocketSteerWhenIdle)
			} else {
				check(steer, WebsocketControlRejected)
			}
			// The legacy entry point must never claim it wrote a late control.
			if err := turn.Submit([]byte(steer), allow); !errors.Is(err, ErrNoActiveResponse) {
				t.Fatalf("legacy submit returned %v", err)
			}
			turn.Bind(WebsocketBinding{AuthID: "replacement"}, write)
			if turn.ObservedTerminal("first") {
				t.Fatal("the new binding inherited the previous terminal")
			}
			check(stop, WebsocketControlRejected)
			check(steer, WebsocketControlRejected)
			if admissions != 0 || writes != 0 {
				t.Fatalf("unexpected admissions %d, writes %d", admissions, writes)
			}
		})
	}
}

func TestWebsocketTurnControlRacesCompletion(t *testing.T) {
	for _, tc := range []struct {
		control string
		late    WebsocketControlAction
	}{
		{`{"type":"response.interrupt","response_id":"first"}`, WebsocketInterruptSettled},
		{`{"type":"response.steer","previous_response_id":"first"}`, WebsocketSteerWhenIdle},
	} {
		for i := 0; i < 32; i++ {
			turn := &WebsocketTurn{Steering: true}
			admissions, writes := 0, 0
			turn.Bind(WebsocketBinding{AuthID: "one"}, func([]byte) error { writes++; return nil })
			turn.Observe("response.created", []byte(`{"response":{"id":"first"}}`))
			done := make(chan struct{})
			go func() {
				defer close(done)
				turn.Observe("response.completed", []byte(`{"response":{"id":"first","status":"completed"}}`))
			}()
			action, err := turn.SubmitControl([]byte(tc.control), func(WebsocketBinding, bool) error { admissions++; return nil }, CorrelationIDs{})
			<-done
			if err != nil || admissions != writes || !(action == WebsocketControlSent && writes == 1 || action == tc.late && writes == 0) {
				t.Fatalf("control %s: action=%v, error=%v, admissions=%d, writes=%d", tc.control, action, err, admissions, writes)
			}
		}
	}
}
