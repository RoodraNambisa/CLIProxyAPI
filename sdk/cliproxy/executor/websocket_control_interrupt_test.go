package executor

import (
	"strings"
	"testing"
)

// A matching terminal after a successfully written control is sufficient even
// for peers that do not send an explicit acknowledgement.
func TestWebsocketInterruptedParentEvidence(t *testing.T) {
	const terminal = `{"type":"response.incomplete","response":{"id":"active","status":"incomplete","incomplete_details":{"reason":"interrupted"}}}`
	for _, tc := range []struct {
		name                string
		payload             string
		sent, refused, want bool
	}{
		{"normal", terminal, true, false, true},
		{"no_control", terminal, false, false, false},
		{"rejected", terminal, true, true, false},
		{"upstream_error", strings.Replace(terminal, `"status":`, `"error":{"message":"no"},"status":`, 1), true, false, false},
		{"explicit_failure", strings.Replace(terminal, `"status":`, `"status_code":500,"status":`, 1), true, false, false},
		{"unrelated", strings.Replace(terminal, `"active"`, `"old"`, 1), true, false, false},
		{"unrelated_envelope", strings.Replace(terminal, `"type":`, `"response_id":"old","type":`, 1), true, false, false},
		{"unknown", strings.Replace(terminal, `"interrupted"`, `"other"`, 1), true, false, false},
		{"deadline", strings.Replace(terminal, `"interrupted"`, `"reasoning_deadline_exceeded"`, 1), true, false, false},
		{"cancelled", strings.Replace(terminal, `"incomplete"`, `"cancelled"`, 1), true, false, false},
		{"invalid_json", terminal + "!", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var turn WebsocketTurn
			write := func([]byte) error { return nil }
			turn.Bind(WebsocketBinding{AuthID: "initial"}, write)
			turn.Observe("response.created", []byte(`{"response":{"id":"active"}}`))
			if tc.sent {
				err := turn.Submit([]byte(`{"type":"response.interrupt","response_id":"active"}`), func(WebsocketBinding, bool) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc.refused {
				turn.Observe("response.interrupt.failed", []byte(`{"response_id":"active"}`))
			}
			turn.Observe("response.incomplete", []byte(tc.payload))
			turn.Detach()
			if turn.InterruptedParent("active") != tc.want || turn.InterruptedParent("other") || turn.InterruptedParent("") {
				t.Fatal("unexpected interrupted parent")
			}
			turn.Bind(WebsocketBinding{AuthID: "replaced"}, write)
			if turn.InterruptedParent("active") {
				t.Fatal("reference survived rebind")
			}
		})
	}
}
