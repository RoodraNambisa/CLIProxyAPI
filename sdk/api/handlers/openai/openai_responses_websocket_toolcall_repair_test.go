package openai

import "testing"

func TestResponsesWebsocketToolPairStateLifecycle(t *testing.T) {
	sessionKey := "test-tool-pair-lifecycle"

	var pairs websocketToolPairRegistry
	state1 := pairs.acquire(sessionKey)
	state2 := pairs.acquire(sessionKey)
	if state1 == nil || state2 == nil {
		t.Fatalf("expected shared websocket tool pair state to be created")
	}
	if state1 != state2 {
		t.Fatalf("expected shared state instance for session %q", sessionKey)
	}

	state1.recordCall("call-1", []byte(`{"type":"function_call","call_id":"call-1"}`))
	if got, ok := state2.getCall("call-1"); !ok || len(got) == 0 {
		t.Fatalf("expected recorded call to be visible across shared state")
	}

	pairs.release(sessionKey, state1)
	if current := pairs.entries[sessionKey]; current.refs != 1 || current.state != state2 {
		t.Fatal("sibling lost its lease")
	}
	pairs.release(sessionKey, state2)
	if len(pairs.entries) != 0 {
		t.Fatal("last lease did not remove tool state and count")
	}
	state3 := pairs.acquire(sessionKey)
	if got, ok := state3.getCall("call-1"); ok || len(got) != 0 {
		t.Fatalf("expected state to be reset after cleanup")
	}
	pairs.release(sessionKey, state1)
	if current := pairs.entries[sessionKey]; current.state != state3 || current.refs != 1 {
		t.Fatal("late release affected new generation")
	}
	pairs.release(sessionKey, state3)
}
