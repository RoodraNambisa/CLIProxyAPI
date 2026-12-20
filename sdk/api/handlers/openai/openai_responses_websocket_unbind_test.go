package openai

import (
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
)

func startBoundResponsesSocket(t *testing.T) (*websocketRecoveryFixture, *websocket.Conn) {
	t.Helper()
	f := startWSRecoveryFixture(t, "", 2, 2)
	selector := auth.NewSessionAffinitySelector(&auth.RoundRobinSelector{})
	t.Cleanup(selector.Stop)
	f.manager.SetSelector(selector)
	c, _, err := websocket.DefaultDialer.Dial(f.endpoint, http.Header{"Session-Id": {"manual-unbind"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetReadDeadline(time.Now().Add(6 * time.Second))
	return f, c
}

func removeWSBinding(t *testing.T, f *websocketRecoveryFixture, all bool) {
	t.Helper()
	// The terminal frame can reach this client just before the stream
	// finalizer commits its routing result.
	rows, enabled := f.manager.SessionBindings("")
	for deadline := time.Now().Add(time.Second); enabled && len(rows) == 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
		rows, enabled = f.manager.SessionBindings("")
	}
	if !enabled || len(rows) != 1 || rows[0].AuthIndex == "" {
		t.Fatalf("expected one binding, got %+v enabled=%v", rows, enabled)
	}
	handle, index := rows[0].SessionID, ""
	if all {
		handle, index = "", rows[0].AuthIndex
	}
	if f.manager.UnbindSession(handle, index) != 1 {
		t.Fatal("binding not removed")
	}
	if rows, _ := f.manager.SessionBindings(""); len(rows) != 0 {
		t.Fatal("binding retained")
	}
}

func TestWebsocketManualUnbindReselects(t *testing.T) {
	for _, mode := range []string{"single", "account", "standalone"} {
		t.Run(mode, func(t *testing.T) {
			f, c := startBoundResponsesSocket(t)
			sendWSRecovery(t, c, "")
			readWSRecovery(t, c, "response.completed")
			removeWSBinding(t, f, mode == "account")
			parent := "resp_1"
			if mode == "standalone" {
				parent = ""
			}
			sendWSRecovery(t, c, parent)
			readWSRecovery(t, c, "response.completed")
			sendWSRecovery(t, c, "resp_2")
			readWSRecovery(t, c, "response.completed")
			f.assert(t, "ws-recover-a:,ws-recover-b:,ws-recover-b:resp_2")
			f.mu.Lock()
			defer f.mu.Unlock()
			if parent != "" && f.inputs[1] != "fixture,fixture" {
				t.Fatalf("missing replay %v", f.inputs)
			}
		})
	}
}

func TestWebsocketManualUnbindInFlight(t *testing.T) {
	f, c := startBoundResponsesSocket(t)
	sendWSRecovery(t, c, "")
	readWSRecovery(t, c, "response.completed")
	removed := make(chan int, 1)
	f.mu.Lock()
	f.beforeCompletion = func(n int) {
		if n != 2 {
			return
		}
		rows, _ := f.manager.SessionBindings("")
		if len(rows) != 1 {
			removed <- 0
			return
		}
		removed <- f.manager.UnbindSession(rows[0].SessionID, "")
	}
	f.mu.Unlock()
	sendWSRecovery(t, c, "resp_1")
	readWSRecovery(t, c, "response.completed")
	if <-removed != 1 {
		t.Fatal("failed to remove in-flight binding")
	}
	// Only a delta remains in the local transcript. The client must
	// resend full input instead of forwarding A's ID or a partial history.
	sendWSRecovery(t, c, "resp_2")
	if got := readWSRecovery(t, c, "error"); got.Get("error.code").Str != "previous_response_not_found" {
		t.Fatalf("got %v", got)
	}
	f.assert(t, "ws-recover-a:,ws-recover-a:resp_1")
	if rows, _ := f.manager.SessionBindings(""); len(rows) != 0 {
		t.Fatal("late completion recreated the binding")
	}
	sendWSRecovery(t, c, "")
	readWSRecovery(t, c, "response.completed")
	f.assert(t, "ws-recover-a:,ws-recover-a:resp_1,ws-recover-b:")
}

func TestWebsocketManualUnbindSteering(t *testing.T) {
	pin := new(session.BindingSignal)
	owner := &responsesWebsocketConversation{affinity: pin, pinnedAuthID: "a", lastResponseID: "r1", lastRequest: []byte(`{"model":"m","input":[]}`), responseAuthID: "a"}
	owner.sharedKey = "manual-unbind-steered-test"
	owner.tools = acquireResponsesWebsocketToolPairState(owner.sharedKey)
	sibling := acquireResponsesWebsocketToolPairState(owner.sharedKey)
	defer releaseResponsesWebsocketToolPairState(owner.sharedKey)
	sibling.recordCall("old", []byte(`{"type":"function_call","call_id":"old"}`))
	states := &responsesWebsocketConversations{states: map[string]*responsesWebsocketConversation{"scope": owner}}
	s := &responsesSocket{steering: true, bound: core.WebsocketBinding{AuthID: "a"}, scope: "scope", model: "m", waiting: "r1"}
	s.releaseUnboundControl(states)
	if s.bound.AuthID != "a" || s.waiting != "r1" {
		t.Fatal("active binding cleared")
	}
	pin.Revoke()
	s.releaseUnboundControl(states)
	if s.bound.AuthID != "" || s.waiting != "" || owner.pinnedAuthID != "" || owner.responseAuthID != "" || owner.lastRequest != nil {
		t.Fatal("steering binding or unsafe input retained")
	}
	if _, found := owner.tools.getCall("old"); found {
		t.Fatal("a detached steering scope borrowed an old tool call")
	}
	if _, found := sibling.getCall("old"); !found {
		t.Fatal("a sibling lost its committed tool call")
	}
	if _, _, err := s.normalize([]byte(`{"type":"response.create","previous_response_id":"r1","input":[]}`), owner, false); err == nil {
		t.Fatal("stale reference accepted")
	}
	if _, _, err := s.normalize([]byte(`{"type":"response.create","model":"m","input":[]}`), owner, false); err != nil {
		t.Fatal("fresh replay rejected")
	}
}
