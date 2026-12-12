package executor

import (
	"errors"
	"testing"
)

func TestWebsocketSteerPolicyBeforeAdmission(t *testing.T) {
	turn := WebsocketTurn{Steering: true}
	denied := errors.New("disabled tool")
	calls, writes := 0, 0
	allow := false
	turn.BindWithSteerPolicy(WebsocketBinding{AuthID: "test"}, func(body []byte) ([]byte, error) {
		if !allow {
			return nil, denied
		}
		return []byte("filtered"), nil
	}, func(b []byte) error {
		writes++
		if string(b) != "filtered" {
			t.Fatal("unfiltered payload")
		}
		return nil
	})
	turn.Observe("response.created", []byte(`{"response":{"id":"one"}}`))
	raw := []byte(`{"type":"response.steer","previous_response_id":"one"}`)
	reserve := func(WebsocketBinding, bool) error { calls++; return nil }
	if err := turn.Submit(raw, reserve); !errors.Is(err, denied) || calls != 0 || writes != 0 {
		t.Fatal(err, calls, writes)
	}
	allow = true
	if err := turn.Submit(raw, reserve); err != nil || calls != 1 || writes != 1 {
		t.Fatal(err, calls, writes)
	}
}

func TestSteerServiceTierFollowsAcceptedControl(t *testing.T) {
	turn := WebsocketTurn{Steering: true}
	turn.BindWithSteerPolicy(WebsocketBinding{AuthID: "test"}, func(body []byte) ([]byte, error) {
		return []byte(`{"service_tier":"default"}`), nil
	}, func([]byte) error { return nil })
	turn.Observe("response.created", []byte(`{"response":{"id":"one"}}`))
	for _, tier := range []string{"priority", "flex"} {
		if err := turn.Submit([]byte(`{"type":"response.steer","previous_response_id":"one","service_tier":"`+tier+`"}`), func(WebsocketBinding, bool) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	turn.Observe("response.steer.accepted", []byte(`{"steer":{"id":"one"}}`))
	turn.Observe("response.steer.failed", []byte(`{"steer":{"id":"two"}}`))
	turn.Observe("response.completed", nil)
	got := turn.Observe("response.created", []byte(`{"response":{"id":"two"}}`))
	if !got.Successor || got.SteerTier == nil || got.SteerTier.Client != "priority" || got.SteerTier.Effective != "default" {
		t.Fatal("successor did not retain the accepted selection")
	}
}
