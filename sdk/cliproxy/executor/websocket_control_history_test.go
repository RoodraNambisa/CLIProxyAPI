package executor

import (
	"errors"
	"strconv"
	"strings"
	"testing"
)

func TestWebsocketSteerConsistentParentEvidence(t *testing.T) {
	const announced = `{"type":"response.created","response":{"previous_response_id":"current"}}`
	for _, tc := range []struct {
		name, id, inner, outer string
		want                   bool
	}{
		{"fresh", "new", "", "", true},
		{"fresh_wrong_parent", "new", "old", "", false},
		{"same_as_parent", "current", "current", "", false},
		{"old_without_parent", "old", "", "", false},
		{"old_with_nested_parent", "old", "current", "", true},
		{"old_with_top_level_parent", "old", "", "current", true},
		{"old_with_conflicting_parents", "old", "current", "other", false},
		{"old_with_conflicting_parents_reversed", "old", "other", "current", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := func(id string) string {
				if id == "" {
					return ""
				}
				return `,"previous_response_id":"` + id + `"`
			}
			frame := func(kind string) []byte {
				return []byte(`{"type":"response.` + kind + `","response":{"id":"` + tc.id + `"` + ref(tc.inner) + `}` + ref(tc.outer) + `}`)
			}
			chain := SteerSuccessors{delivered: []string{"old"}}
			creation := chain
			if creation.ObserveCreation(frame("created"), tc.id, "current") != tc.want {
				t.Fatal("creation used a different parent policy")
			}
			chain.ObserveCreation([]byte(announced), "", "current")
			if chain.ObserveBody(frame("output_text.delta"), "current") != tc.want {
				t.Fatal("body used a different parent policy")
			}
			if chain.ConfirmTerminal(frame("completed"), tc.id, "current") != tc.want {
				t.Fatal("completion used a different parent policy")
			}
		})
	}
}

func TestWebsocketSteerPartialParentEvidence(t *testing.T) {
	chain := SteerSuccessors{delivered: []string{"old", "other"}}
	chain.ObserveCreation([]byte(`{"response":{"previous_response_id":"current"}}`), "", "current")
	delta := []byte(`{"type":"response.output_text.delta","response_id":"old"}`)
	if chain.ObserveBody(delta, "current") {
		t.Fatal("an uncorrelated old response supplied output")
	}
	if !chain.ObserveBody([]byte(`{"type":"response.output_item.added","response_id":"old","previous_response_id":"current"}`), "current") {
		t.Fatal("the explicit parent did not disambiguate the old response ID")
	}
	for _, frame := range []string{
		`{"response_id":"other"}`,
		`{"response_id":"old","previous_response_id":"other"}`,
		`{"response_id":"old","previous_response_id":"current","response":{"previous_response_id":"other"}}`,
	} {
		if chain.ObserveBody([]byte(frame), "current") {
			t.Fatalf("accepted stale output %s", frame)
		}
	}
	if !chain.ObserveBody(delta, "current") || chain.ConfirmTerminal([]byte(`{"response":{"id":"old"}}`), "old", "current") {
		t.Fatal("body continuity should not authorize a replayed terminal")
	}
}

func TestWebsocketSteerFlatAnnouncement(t *testing.T) {
	for _, tc := range []struct {
		frame string
		want  bool
	}{
		{`{"response_id":"old","previous_response_id":"current"}`, true},
		{`{"response_id":"old","previous_response_id":"other"}`, false},
		{`{"response_id":"old"}`, false},
		{`{"response_id":"old","previous_response_id":"current","response":{"previous_response_id":"other"}}`, false},
		{`{"response_id":"old","previous_response_id":"current","response":42}`, false},
		{`{"previous_response_id":"current"}`, false},
		{`{"response_id":"current","previous_response_id":"current"}`, false},
	} {
		chain := SteerSuccessors{delivered: []string{"old"}}
		payload := []byte(tc.frame)
		if chain.ObserveCreation(payload, "", "current") {
			t.Fatal("a provisional announcement established a control target")
		}
		clear(payload)
		if chain.ObserveBody([]byte(`{"type":"response.output_text.delta","response_id":"old"}`), "current") != tc.want ||
			chain.ConfirmTerminal([]byte(`{"response":{"id":"old","previous_response_id":"current"}}`), "old", "current") != tc.want {
			t.Fatalf("incorrect provisional identity for %s", tc.frame)
		}
	}
}

func TestWebsocketSteerAncestorHistoryIsBounded(t *testing.T) {
	var chain SteerSuccessors
	parent := strings.Repeat("p", maxSteerIDBytes+1)
	for i := range maxSteerHistory + 1 {
		id := strconv.Itoa(i)
		if !chain.Accept([]byte(`{"response":{"id":"`+id+`"}}`), id, parent) {
			t.Fatal("a child without a back-reference was rejected")
		}
		if i == 0 && !chain.ancestors[0].hashed {
			t.Fatal("oversize parent was retained in full")
		}
		parent = id
	}
	if len(chain.ancestors) != maxSteerHistory || chain.Accept([]byte(`{"response":{"id":"0"}}`), "0", parent) {
		t.Fatal("replayed ancestor claimed a successor or exceeded the window")
	}
}

func TestWebsocketTurnHistoryKeysAndReceiptLifetime(t *testing.T) {
	const control = `{"type":"response.steer","previous_response_id":"r1"}`
	longID := strings.Repeat("s", 4096)
	key := steerHistoryKey(longID)
	if !key.hashed || len(key.value) != 32 || key == steerHistoryKey(key.value) || key == steerHistoryKey(longID+"x") {
		t.Fatal("oversized and literal IDs must have distinct bounded keys")
	}
	turn := &WebsocketTurn{Steering: true, InitialSteer: []byte(control)}
	turn.Bind(WebsocketBinding{}, nil)
	turn.Observe("response.steer.accepted", []byte(`{"steer":{"id":"old","previous_response_id":"other"}}`))
	if turn.ObservedInitialSteer("old") {
		t.Fatal("foreign receipt claimed the initial steer")
	}
	turn.Observe("response.steer.accepted", []byte(`{"steer":{"id":"`+longID+`","previous_response_id":"r1"}}`))
	turn.Observe("response.steer.accepted", []byte(`{"steer":{"id":"unsubmitted","previous_response_id":"r1"}}`))
	turn.Detach()
	if !turn.ObservedInitialSteer(longID) || turn.ObservedInitialSteer("unsubmitted") {
		t.Fatal("reader teardown lost the receipt or attributed it to a different submission")
	}
	turn.Bind(WebsocketBinding{}, nil)
	if turn.ObservedInitialSteer(longID) {
		t.Fatal("receipt survived a new binding")
	}
}

func TestWebsocketTurnSteerTerminalAliases(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		allow        bool
	}{
		{"body_status", `"body":{"status":400}`, false},
		{"body_status_code", `"body":{"status_code":599}`, false},
		{"status_code", `"status_code":429.0`, false},
		{"code", `"code":500`, false},
		{"body_error", `"body":{"error":"failed"}`, false},
		{"null_errors", `"error":null,"body":{"error":null},"status":200`, true},
		{"non_status", `"code":"429","status":400.5,"body":{"status_code":600}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turn := &WebsocketTurn{Steering: true}
			turn.Bind(WebsocketBinding{}, nil)
			turn.Observe("response.created", []byte(`{"response":{"id":"r1"}}`))
			turn.Observe("response.done", []byte(`{"response":{"id":"r1","status":"completed"},`+tc.fields+`}`))
			turn.Detach()
			action, err := turn.SubmitControl([]byte(`{"type":"response.steer","previous_response_id":"r1"}`), func(WebsocketBinding, bool) error {
				t.Fatal("finished turn attempted admission")
				return nil
			}, CorrelationIDs{})
			if tc.allow {
				if action != WebsocketSteerWhenIdle || err != nil {
					t.Fatal("valid parent lost its continuation")
				}
			} else if action != WebsocketControlRejected || !errors.Is(err, ErrNoActiveResponse) {
				t.Fatal("failure offered a new admission")
			}
		})
	}
}

func TestWebsocketTurnDeliveredParentRequiresOriginalBinding(t *testing.T) {
	const control = `{"type":"response.steer","previous_response_id":"old"}`
	const parent = `{"type":"response.completed","response":{"id":"old","status":"completed"}}`
	original := WebsocketBinding{AuthID: "one", InstanceID: "original"}
	for _, tc := range []struct {
		name                       string
		delivered, changed, rebind bool
		auth                       string
		want                       WebsocketFrameAction
	}{
		{"same connection", true, false, false, "one", WebsocketDuplicateTerminal},
		{"unconfirmed", false, false, false, "one", WebsocketForward},
		{"replacement connection", true, true, false, "one", WebsocketForward},
		{"different account", true, false, false, "two", WebsocketForward},
		{"rebound instance", true, false, true, "one", WebsocketForward},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turn := &WebsocketTurn{Steering: true, PreviousAuthID: tc.auth, InitialSteer: []byte(control), InitialParentDelivered: tc.delivered}
			if tc.changed {
				turn.MarkConnectionChanged()
			}
			turn.Bind(original, nil)
			if tc.rebind {
				turn.Detach()
				turn.Bind(WebsocketBinding{AuthID: "one", InstanceID: "replacement"}, nil)
			}
			observeSteerReceipt(turn, "accepted", "old", "ack")
			if _, got := turn.ObserveFrame("response.completed", []byte(parent)); got != tc.want {
				t.Fatalf("parent action=%v want %v", got, tc.want)
			}
			action, err := turn.SubmitControl([]byte(control), func(WebsocketBinding, bool) error {
				t.Fatal("history authorized another steer")
				return nil
			}, CorrelationIDs{})
			if action != WebsocketControlRejected || !errors.Is(err, ErrNoActiveResponse) {
				t.Fatalf("unexpected readmission action=%v error=%v", action, err)
			}
		})
	}
}
