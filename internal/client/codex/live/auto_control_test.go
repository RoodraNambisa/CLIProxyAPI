package live

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const autoGreeting = `{"type":"session.started","session":{"id":"call_sideband","status":"active"}}`

func autoConfig() *config.Config {
	cfg := mediaTestHandlerConfig()
	cfg.Codex.LiveMediaRelay.Mode = config.LiveMediaAuto
	cfg.Codex.LiveMediaRelay.Enabled = false
	return cfg
}

func autoFixture(t *testing.T, serve func(http.ResponseWriter, *http.Request)) (*Handler, *usageSink) {
	t.Helper()
	h, _, _, _ := newLiveCallsFixture(t, autoConfig(), serve)
	return h, observeUsage(t, h)
}

func autoWS(t *testing.T, w http.ResponseWriter, r *http.Request, first string) *websocket.Conn {
	t.Helper()
	if r.URL.Path != "/v1/live/call_sideband" || r.Header.Get("OpenAI-Alpha") != realtimeAlphaV2 || r.Header.Get("Authorization") != "Bearer fixture-oauth" || r.Header.Get("Cookie") != "" {
		t.Error("incorrect control route or credential")
	}
	up := websocket.Upgrader{}
	conn, err := up.Upgrade(w, r, nil)
	if err != nil {
		t.Error(err)
		return nil
	}
	if first != "" {
		if err = conn.WriteMessage(websocket.TextMessage, []byte(first)); err != nil {
			t.Error(err)
		}
	}
	return conn
}

func autoCall(t *testing.T, h *Handler) {
	t.Helper()
	w := callHandlerRequest(t, h, "/v1/realtime/calls", "application/sdp", strings.NewReader("v=0"))
	if w.Code != 200 || w.Body.String() != "v=0" || w.Header().Get("Location") != "/v1/realtime/calls/call_sideband" {
		t.Fatalf("bad call setup: %d %s", w.Code, w.Body.String())
	}
}

func waitReleased(t *testing.T, h *Handler) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		h.calls.mu.Lock()
		n := len(h.calls.entries) + len(h.calls.heldIDs) + h.calls.reserved
		h.calls.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("call, reservation or held ID leaked")
}

func TestAutoWebRTCClientSharesUpstream(t *testing.T) {
	var joins, offers atomic.Int32
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			offers.Add(1)
			writeSidebandCall(w)
			return
		}
		joins.Add(1)
		conn := autoWS(t, w, r, autoGreeting)
		if conn == nil {
			return
		}
		defer conn.Close()
		for {
			k, b, e := conn.ReadMessage()
			if e != nil {
				return
			}
			if string(b) == `{"type":"session.close"}` {
				_ = conn.WriteMessage(k, []byte(rtcClosed))
				return
			}
			if err := conn.WriteMessage(k, b); err != nil {
				return
			}
		}
	})
	autoCall(t, h)
	if joins.Load() != 1 {
		t.Fatal("answer preceded control attach")
	}
	endpoint := serveSidebandFixture(t, h) + "/v1/live/call_sideband"
	if conn, resp, err := liveTestDial(t, endpoint, "other-caller"); err == nil || resp == nil || resp.StatusCode != 404 {
		if conn != nil {
			conn.Close()
		}
		t.Fatal("wrong owner")
	} else {
		closeRealtimeResponse(resp)
	}
	conn, resp, err := liveTestDial(t, endpoint, "fixture-caller")
	closeRealtimeResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	expectUsageFrame(t, conn, autoGreeting)
	if dup, resp, err := liveTestDial(t, endpoint, "fixture-caller"); err == nil || resp == nil || resp.StatusCode != 409 {
		if dup != nil {
			dup.Close()
		}
		t.Fatal("duplicate peer accepted")
	} else {
		closeRealtimeResponse(resp)
	}
	// Check both directions before the upstream provides a settlement.
	msg := `{"type":"session.update","session":{}}`
	if err := conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
		t.Fatal(err)
	}
	expectUsageFrame(t, conn, msg)
	sink.empty()
	h.UpdateConfig(&config.Config{})
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"session.close"}`)); err != nil {
		t.Fatal(err)
	}
	expectUsageFrame(t, conn, rtcClosed)
	got := sink.next()
	if got.Media == nil || got.Media.WebRTCMode != "auto" || got.Media.WebRTCTransport != "direct" || got.Media.WebRTCControl != "shared" || got.Media.Seconds != 8.8 || joins.Load() != 1 || offers.Load() != 1 {
		t.Fatalf("incorrect shared usage: %+v", got.Media)
	}
	waitReleased(t, h)
	sink.empty()
}

func TestAutoWebRTCReconnectAndDeduplicate(t *testing.T) {
	var joins, offers atomic.Int32
	release := make(chan struct{})
	ended := make(chan struct{})
	defer close(ended)
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			offers.Add(1)
			writeSidebandCall(w)
			return
		}
		n := joins.Add(1)
		if n == 1 {
			http.Error(w, "retry", 503)
			return
		}
		first := ""
		if n == 2 {
			first = autoGreeting
		}
		conn := autoWS(t, w, r, first)
		if conn == nil {
			return
		}
		defer conn.Close()
		if n == 2 {
			select {
			case <-release:
			case <-ended:
				return
			}
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"session.usage.updated","usage":{"seconds":3}}`))
		if n > 2 {
			_ = conn.WriteMessage(websocket.TextMessage, []byte(rtcClosed))
		}
	})
	autoCall(t, h)
	h.UpdateConfig(&config.Config{})
	close(release)
	got := sink.next()
	if got.Media == nil || got.Media.WebRTCControl != "automatic" || got.Media.WebRTCReconnects != 1 || got.Media.Seconds != 8.8 || got.Media.Status != "reported" || joins.Load() != 3 || offers.Load() != 1 {
		t.Fatalf("rejoin did not retain correct session: %+v", got.Media)
	}
	waitReleased(t, h)
	sink.empty()
}

func TestAutoWebRTCGracefulHangup(t *testing.T) {
	var hangups atomic.Int32
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/hangup") {
			hangups.Add(1)
			w.WriteHeader(204)
			return
		}
		if r.Method == "POST" {
			writeSidebandCall(w)
			return
		}
		conn := autoWS(t, w, r, autoGreeting)
		if conn == nil {
			return
		}
		defer conn.Close()
		_, data, err := conn.ReadMessage()
		if err != nil || !bytes.Equal(data, []byte(`{"type":"session.close"}`)) {
			t.Error("expected graceful close")
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(rtcClosed))
	})
	autoCall(t, h)
	c, w := hangupHandlerContext(t, "call_sideband", "fixture-caller")
	c.Request.Body = http.NoBody
	h.HandleHangup(c)
	if c.Writer.Status() != 204 || hangups.Load() != 0 {
		t.Errorf("unexpected duplicate hangup %d", w.Code)
	}
	if got := sink.next(); got.Media == nil || got.Media.Seconds != 8.8 {
		t.Fatal("missed final settlement")
	}
	waitReleased(t, h)
}

func TestAutoWebRTCCancelBeforeGreeting(t *testing.T) {
	ready := make(chan struct{})
	cleanup := make(chan struct{}, 1)
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/hangup") {
			cleanup <- struct{}{}
			w.WriteHeader(204)
			return
		}
		if r.Method == "POST" {
			writeSidebandCall(w)
			return
		}
		conn := autoWS(t, w, r, "")
		if conn == nil {
			return
		}
		defer conn.Close()
		close(ready)
		_, _, _ = conn.ReadMessage()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c, w := liveHandlerRequest(ctx, "fixture-caller", "")
	c.Request, _ = http.NewRequestWithContext(ctx, "POST", "/v1/realtime/calls", strings.NewReader("v=0"))
	c.Request.Header.Set("Content-Type", "application/sdp")
	done := make(chan struct{})
	go func() { defer close(done); h.HandleCall(c) }()
	receiveMediaValue(t, ready)
	cancel()
	receiveMediaValue(t, done)
	receiveMediaValue(t, cleanup)
	if w.Code == 200 {
		t.Error("answer escaped on cancellation")
	}
	waitReleased(t, h)
	sink.empty()
}
