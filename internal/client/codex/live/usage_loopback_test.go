package live

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

const forgedClose = `{"type":"session.closed","usage":{"seconds":99999}}`

func expectUsageFrame(t *testing.T, conn *websocket.Conn, want string) {
	t.Helper()
	match := make(chan bool, 1)
	go func() {
		kind, data, err := conn.ReadMessage()
		match <- err == nil && kind == websocket.TextMessage && string(data) == want
	}()
	if !receiveMediaValue(t, match) {
		t.Fatal("expected WebSocket frame changed or lost")
	}
}

func TestSessionUsageWebSocketAlias(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	h, m, endpoint, id := newDirectLiveFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("model") != registry.CodexRealtimeModelID {
			t.Error("legacy alias not resolved")
		}
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer closeRealtimeSocket(conn)
		if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.done","response":{"id":"real","usage":{"input_tokens":1,"output_tokens":2}}}`)); err != nil {
			t.Error(err)
		}
	})
	a, _ := m.GetByID(id)
	a.Prefix = "team"
	if _, err := m.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	m.SetOAuthModelAlias(map[string][]config.OAuthModelAlias{"codex": {{Name: registry.CodexLiveModelID, Alias: "voice"}}})
	registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "team/voice", UpstreamID: registry.CodexLiveModelID, Type: registry.CodexRealtimeModelType}})
	sink := observeUsage(t, h)
	conn, resp, err := liveTestDial(t, endpoint+"?model=team%2Fvoice", "fixture-caller")
	closeRealtimeResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRealtimeSocket(conn)
	if r := sink.next(); r.Model != registry.CodexRealtimeModelID || r.ResponseModel != "" || r.Detail.ResponseModel != "" || r.Detail.TotalTokens != 3 {
		t.Fatal("usage lost the resolved WS wire model or invented a response model")
	}
}

func TestSessionUsageHangupNotFound(t *testing.T) {
	for _, mode := range []string{"unobserved", "sideband", "media"} {
		t.Run(mode, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Codex.LiveEnabled = true
			var attempts atomic.Int32
			h, _, _, _ := newLiveCallsFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/hangup") {
					writeSidebandCall(w)
					return
				}
				switch attempts.Add(1) {
				case 1:
					w.WriteHeader(http.StatusTooManyRequests)
				case 2:
					w.WriteHeader(http.StatusNotFound)
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			})
			sink := observeUsage(t, h)
			if w := callHandlerRequest(t, h, "/v1/realtime/calls", "application/json", strings.NewReader(`{"sdp":"v=0","session":{"model":"gpt-realtime"}}`)); w.Code != 200 {
				t.Fatal("failed to create local WebRTC call")
			}
			c, _ := hangupHandlerContext(t, "call_sideband", "fixture-caller")
			owner, _ := requestCallOwner(c)
			call := h.calls.find("call_sideband", owner)
			if call == nil {
				t.Fatal("missing local call")
			}
			switch mode {
			case "sideband":
				if got, busy := h.calls.claim(call.id, owner); got != call || busy {
					t.Fatal("sideband claim failed")
				}
			case "media":
				call.mediaDone = make(chan struct{})
			}
			for _, want := range []int{429, 404, 204} {
				c, w := hangupHandlerContext(t, call.id, "fixture-caller")
				h.HandleHangup(c)
				if w.Code != want {
					t.Fatalf("hangup status %d, want %d", w.Code, want)
				}
				if want == 204 || want == 404 && mode == "unobserved" {
					break
				}
				if h.calls.find(call.id, owner) != call || call.lease.Context().Err() != nil {
					t.Fatal("premature release after retryable rejection")
				}
				sink.empty()
			}
			if h.calls.find(call.id, owner) != nil || call.lease.Context().Err() == nil {
				t.Fatal("call still occupies a slot")
			}
			if r := sink.next(); r.Media == nil || r.Media.Status != "unknown" || r.Model != registry.CodexLiveModelID || r.ResponseModel != "" {
				t.Fatal("missing blind call usage or wrong WebRTC wire model")
			}
		})
	}
}

func TestSessionUsageDirectWSLoopback(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	const model = "gpt-realtime-2.1"
	oversize := `{"type":"response.done","response":{"id":"huge","output":"` + strings.Repeat("a", 2*mediaDataMessageMaxSize) + `","usage":{"total_tokens":99}}}`
	second := `{"type":"response.done","response":{"id":"r2","usage":{"input_tokens":3,"output_tokens":5}}}`
	frames := []string{oversize, realtimeDone, strings.Replace(realtimeDone, "first", "replay", 1), second, rtcClosed}
	var attempts atomic.Int32
	h, _, endpoint, id := newDirectLiveFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		upgrader := websocket.Upgrader{Subprotocols: []string{"realtime"}}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer closeRealtimeSocket(conn)
		_, got, err := conn.ReadMessage()
		if err != nil || string(got) != forgedClose {
			t.Error("client frame was not relayed")
			return
		}
		for _, body := range frames {
			if err := conn.WriteMessage(websocket.TextMessage, []byte(body)); err != nil {
				t.Error(err)
				return
			}
		}
		_, _, _ = conn.ReadMessage()
	})
	sink := observeUsage(t, h)
	conn, resp, err := liveTestDial(t, endpoint+"?model="+model, "fixture-caller")
	closeRealtimeResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRealtimeSocket(conn)
	if err := conn.WriteMessage(websocket.TextMessage, []byte(forgedClose)); err != nil {
		t.Fatal(err)
	}
	for _, frame := range frames {
		expectUsageFrame(t, conn, frame)
	}
	for i, total := range []int64{75, 8} {
		r := sink.next()
		if r.Media == nil || *r.Media != (usage.MediaUsage{Kind: "realtime", Status: "reported"}) || r.Detail.TotalTokens != total || r.Auxiliary != (i > 0) ||
			r.AuthID != id || r.AuthIndex == "" || r.Provider != "codex" || r.Model != model || r.APIKey != "fixture-caller" || r.UpstreamTransport != usage.TransportWebSocket {
			t.Fatalf("incorrect attribution or usage for turn %d", i)
		}
	}
	if attempts.Load() != 1 {
		t.Fatal("unexpected upstream connection")
	}
	closeRealtimeSocket(conn)
	h.Close()
	sink.empty()
}

func TestSessionUsageOAuthWebRTCLoopback(t *testing.T) {
	for _, tc := range []struct {
		name          string
		relay, hangup bool
		tokensOn      string
	}{
		{name: "sideband"}, {name: "relay-and-sideband", relay: true},
		{name: "sideband-404", hangup: true}, {name: "relay-and-sideband-404", relay: true, hangup: true},
		{name: "closed-on-data-before-tokens", relay: true, hangup: true, tokensOn: "sideband"},
		{name: "closed-on-sideband-before-tokens", relay: true, hangup: true, tokensOn: "data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relay := tc.relay
			const model = "gpt-realtime-2.1"
			client := localMediaPeer(t, localMediaAPI(t))
			localMediaTrack(t, client)
			channel, err := client.CreateDataChannel(realtimeDataChannelLabel, nil)
			if err != nil {
				t.Fatal(err)
			}
			opened, down := make(chan struct{}), make(chan string, 1)
			channel.OnOpen(func() { close(opened) })
			channel.OnMessage(func(m webrtc.DataChannelMessage) { down <- string(m.Data) })
			clientOffer := localMediaDescription(t, client, true)
			upstream := localMediaPeer(t, localMediaAPI(t))
			localMediaTrack(t, upstream)
			ready, up := make(chan *webrtc.DataChannel, 1), make(chan string, 1)
			upstream.OnDataChannel(func(dc *webrtc.DataChannel) {
				dc.OnOpen(func() { ready <- dc })
				dc.OnMessage(func(m webrtc.DataChannelMessage) { up <- string(m.Data) })
			})
			cfg := mediaTestHandlerConfig()
			cfg.Codex.LiveMediaRelay.Enabled = relay
			controls := make(chan *websocket.Conn, 1)
			var posts, joins, hangups atomic.Int32
			h, _, _, id := newLiveCallsFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/hangup") {
					hangups.Add(1)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if r.Method == http.MethodGet {
					joins.Add(1)
					u := websocket.Upgrader{Subprotocols: []string{"realtime"}}
					conn, err := u.Upgrade(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer closeRealtimeSocket(conn)
					controls <- conn
					_, _, _ = conn.ReadMessage()
					return
				}
				posts.Add(1)
				var p struct{ SDP string }
				if json.NewDecoder(r.Body).Decode(&p) != nil || p.SDP == "" {
					t.Error("invalid local WebRTC offer")
					w.WriteHeader(400)
					return
				}
				answer := publicLiveAnswer(t, r.Context(), upstream, p.SDP)
				w.Header().Set("Location", "/v1/realtime/calls/call_usage")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(answer))
			})
			if relay {
				useLocalHandlerMedia(t, h)
			}
			sink := observeUsage(t, h)
			payload, _ := json.Marshal(map[string]any{"session": map[string]string{"model": model}, "sdp": clientOffer})
			w := callHandlerRequest(t, h, "/v1/realtime/calls", "application/json", bytes.NewReader(payload))
			if w.Code != 201 || client.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: w.Body.String()}) != nil {
				t.Fatalf("local WebRTC setup failed (%d)", w.Code)
			}
			receiveMediaValue(t, opened)
			remote := receiveMediaValue(t, ready)
			if channel.SendText(forgedClose) != nil || receiveMediaValue(t, up) != forgedClose {
				t.Fatal("downstream frame changed")
			}
			sendData := func(event string) {
				t.Helper()
				if remote.SendText(event) != nil || receiveMediaValue(t, down) != event {
					t.Fatal("upstream frame changed")
				}
			}
			check := func() {
				t.Helper()
				r := sink.next()
				if tc.tokensOn != "" {
					if r.Auxiliary || r.Media == nil || r.Media.Kind != "realtime" || r.Detail.TotalTokens != 75 || r.Media.Seconds != 0 {
						t.Fatal("late response.done lost to the other channel's duration")
					}
					return
				}
				mode := config.LiveMediaDirect
				if relay {
					mode = config.LiveMediaRelay
				}
				if r.Media == nil || *r.Media != (usage.MediaUsage{Kind: "live", Status: "reported", ActiveSeconds: 8.8, Seconds: 8.8, WebRTCMode: mode, WebRTCTransport: mode, WebRTCControl: "client"}) ||
					r.Auxiliary || r.Detail != (usage.Detail{}) || r.Model != model || r.AuthID != id || r.APIKey != "fixture-caller" {
					t.Fatal("WebRTC did not retain upstream model and millisecond usage")
				}
			}
			if !relay {
				sendData(rtcClosed)
				sink.empty()
			}
			endpoint := serveSidebandFixture(t, h) + "/v1/realtime?call_id=call_usage"
			conn, resp, err := liveTestDial(t, endpoint, "fixture-caller")
			closeRealtimeResponse(resp)
			if err != nil {
				t.Fatal(err)
			}
			defer closeRealtimeSocket(conn)
			control := receiveMediaValue(t, controls)
			sendControl := func(event string) {
				t.Helper()
				// Reading the following frame also proves the relay finished
				// observing the preceding one before the other path sends.
				for _, body := range []string{event, "tail"} {
					if err := control.WriteMessage(websocket.TextMessage, []byte(body)); err != nil {
						t.Fatal(err)
					}
					expectUsageFrame(t, conn, body)
				}
			}
			switch tc.tokensOn {
			case "sideband":
				sendData(rtcClosed)
				sendControl(realtimeDone)
			case "data":
				sendControl(rtcClosed)
				sendData(realtimeDone)
			default:
				if relay {
					sendData(rtcClosed)
				}
				sendControl(rtcClosed)
			}
			if !tc.hangup {
				check()
			}
			c, res := hangupHandlerContext(t, "call_usage", "fixture-caller")
			owner, _ := requestCallOwner(c)
			call := h.calls.find("call_usage", owner)
			if call == nil {
				t.Fatal("call removed while still forwarding")
			}
			var wantHangups int32
			if tc.hangup {
				h.HandleHangup(c)
				if res.Code != http.StatusNotFound {
					t.Fatalf("upstream 404 changed to %d", res.Code)
				}
				check()
				wantHangups = 1
			} else {
				closeRealtimeSocket(conn)
				_ = channel.Close()
			}
			receiveMediaValue(t, call.lease.Context().Done())
			assertMediaHandlerReleased(t, h)
			sink.empty()
			if posts.Load() != 1 || joins.Load() != 1 || hangups.Load() != wantHangups {
				t.Fatal("usage capture initiated an extra request")
			}
		})
	}
}
