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
