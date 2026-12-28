package live

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestAutoWebRTCHoldClientDuringRecovery(t *testing.T) {
	var creates, joins atomic.Int32
	second := make(chan struct{})
	resume := make(chan struct{})
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			creates.Add(1)
			writeSidebandCall(w)
			return
		}
		n := joins.Add(1)
		if n == 1 {
			conn := autoWS(t, w, r, autoGreeting)
			if conn == nil {
				return
			}
			defer conn.Close()
			_, data, err := conn.ReadMessage()
			if err != nil || string(data) != "first" {
				t.Error("first command missing")
			}
			return
		}
		if n != 2 {
			t.Error("unexpected third attachment")
			w.WriteHeader(501)
			return
		}
		close(second)
		<-resume
		conn := autoWS(t, w, r, "")
		if conn == nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := conn.ReadMessage()
		if err != nil || string(data) != "second" {
			t.Error("command lost or previous command replayed")
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(rtcClosed))
	})
	autoCall(t, h)
	endpoint := serveSidebandFixture(t, h) + "/v1/realtime?call_id=call_sideband"
	conn, response, err := liveTestDial(t, endpoint, "fixture-caller")
	closeRealtimeResponse(response)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	expectUsageFrame(t, conn, autoGreeting)
	if err := conn.WriteMessage(websocket.TextMessage, []byte("first")); err != nil {
		t.Fatal(err)
	}
	receiveMediaValue(t, second)
	if err := conn.WriteMessage(websocket.TextMessage, []byte("second")); err != nil {
		t.Fatal(err)
	}
	close(resume)
	expectUsageFrame(t, conn, rtcClosed)
	record := sink.next()
	if creates.Load() != 1 || joins.Load() != 2 || record.Media == nil || record.Media.Seconds != 8.8 || record.Media.WebRTCControl != "shared" || record.Media.WebRTCReconnects != 1 {
		t.Errorf("incorrect recovery: %+v", record.Media)
	}
	waitReleased(t, h)
	sink.empty()
}

func TestAutoWebRTCLostControlDoesNotRecreateCall(t *testing.T) {
	var creates, joins, hangups atomic.Int32
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/hangup"):
			hangups.Add(1)
			w.WriteHeader(200)
		case r.Method == "POST":
			creates.Add(1)
			writeSidebandCall(w)
		case joins.Add(1) == 1:
			conn := autoWS(t, w, r, autoGreeting)
			if conn != nil {
				_ = conn.Close()
			}
		default:
			w.WriteHeader(503)
		}
	})
	autoCall(t, h)
	c, _ := hangupHandlerContext(t, "call_sideband", "fixture-caller")
	owner, _ := requestCallOwner(c)
	call := h.calls.find("call_sideband", owner)
	if call == nil {
		t.Fatal("call unexpectedly removed")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		call.usage.mu.Lock()
		failed := call.usage.rtc.failed
		call.usage.mu.Unlock()
		if failed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("reconnect did not stop")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if creates.Load() != 1 || hangups.Load() != 0 || joins.Load() != 3 {
		t.Fatal("media changed after control loss")
	}
	h.HandleHangup(c)
	record := sink.next()
	if record.Media == nil || record.Media.Status != "unknown" || record.Media.WebRTCGap != "disconnected" || hangups.Load() != 1 {
		t.Fatalf("expected control gap and authorized hangup, got %+v", record.Media)
	}
	waitReleased(t, h)
}

// Multiple direct calls can share the same OAuth account. Route, meter and
// release by call identity even when their terminal events arrive together.
func TestAutoWebRTCParallelCallIsolation(t *testing.T) {
	const count = 12
	finish := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(finish) })
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			var b struct{ Seq int }
			if json.NewDecoder(r.Body).Decode(&b) != nil || b.Seq < 1 || b.Seq > count {
				w.WriteHeader(400)
				return
			}
			w.Header().Set("Location", fmt.Sprintf("/v1/realtime/calls/call_%d", b.Seq))
			_, _ = w.Write([]byte("v=0"))
			return
		}
		var n int
		if _, err := fmt.Sscanf(r.URL.Path, "/v1/live/call_%d", &n); err != nil {
			t.Error("unexpected attach target")
			return
		}
		upgrade := websocket.Upgrader{}
		ws, err := upgrade.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		_ = ws.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"type":"session.started","session":{"id":"call_%d"}}`, n)))
		<-finish
		// Skip a large unrelated event without losing the following usage.
		_ = ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"turn.delta","delta":"`+strings.Repeat("x", mediaDataMessageMaxSize+1)+`"}`))
		_ = ws.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"type":"session.closed","usage":{"seconds":%d}}`, n)))
	})
	var wg sync.WaitGroup
	for i := 1; i <= count; i++ {
		wg.Go(func() {
			c, w := liveHandlerRequest(t.Context(), fmt.Sprintf("caller-%d", i), "")
			c.Request, _ = http.NewRequestWithContext(t.Context(), "POST", "/v1/realtime/calls", strings.NewReader(fmt.Sprintf(`{"sdp":"v=0","seq":%d}`, i)))
			c.Request.Header.Set("Content-Type", "application/json")
			h.HandleCall(c)
			if w.Code != 200 || w.Header().Get("Location") != fmt.Sprintf("/v1/realtime/calls/call_%d", i) {
				t.Errorf("caller %d: %d", i, w.Code)
			}
		})
	}
	wg.Wait()
	release.Do(func() { close(finish) })
	if t.Failed() {
		return
	}
	seen := map[string]bool{}
	for range count {
		r := sink.next()
		if r.Media == nil || r.APIKey != fmt.Sprintf("caller-%.0f", r.Media.Seconds) || seen[r.APIKey] {
			t.Fatal("usage attributed to a different call")
		}
		seen[r.APIKey] = true
	}
	waitReleased(t, h)
	sink.empty()
}
