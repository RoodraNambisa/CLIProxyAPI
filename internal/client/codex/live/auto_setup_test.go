package live

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pion/webrtc/v4"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestAutoWebRTCFallsBackOnlyAfterRelease(t *testing.T) {
	client := localMediaPeer(t, localMediaAPI(t))
	localMediaTrack(t, client)
	events, err := client.CreateDataChannel(realtimeDataChannelLabel, nil)
	if err != nil {
		t.Fatal(err)
	}
	data := make(chan string, 1)
	events.OnMessage(func(m webrtc.DataChannelMessage) { data <- string(m.Data) })
	original := localMediaDescription(t, client, true)
	upstream := localMediaPeer(t, localMediaAPI(t))
	localMediaTrack(t, upstream)
	ready := make(chan *webrtc.DataChannel, 1)
	upstream.OnDataChannel(func(dc *webrtc.DataChannel) { dc.OnOpen(func() { ready <- dc }) })
	var offers, hangups, attaches atomic.Int32
	h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-oauth" {
			t.Error("credential changed")
		}
		switch {
		case r.Method == http.MethodGet:
			attaches.Add(1)
			w.WriteHeader(http.StatusNotImplemented)
		case strings.HasSuffix(r.URL.Path, "/hangup"):
			if r.URL.Path != "/v1/realtime/calls/call_sideband/hangup" || offers.Load() != 1 {
				t.Error("incorrect rollback")
			}
			hangups.Add(1)
			w.WriteHeader(204)
		default:
			var request struct {
				SDP     string
				Options json.RawMessage
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || string(request.Options) != "9007199254740993" {
				t.Error("lost original options")
				w.WriteHeader(400)
				return
			}
			if offers.Add(1) == 1 {
				if request.SDP != original {
					t.Error("direct SDP changed")
				}
				writeSidebandCall(w)
				return
			}
			if hangups.Load() != 1 || request.SDP == original || request.SDP == "" {
				t.Error("replayed direct offer or skipped cleanup")
				w.WriteHeader(400)
				return
			}
			answer := publicLiveAnswer(t, r.Context(), upstream, request.SDP)
			w.Header().Set("Location", "/v1/realtime/calls/call_relay")
			w.WriteHeader(201)
			_, _ = w.Write([]byte(answer))
		}
	})
	useLocalHandlerMedia(t, h)
	body, _ := json.Marshal(map[string]any{"sdp": original, "options": json.RawMessage("9007199254740993")})
	w := callHandlerRequest(t, h, "/v1/live", "application/json", bytes.NewReader(body))
	if w.Code != 201 || w.Header().Get("Location") != "/v1/live/call_relay" || offers.Load() != 2 || attaches.Load() != 1 || hangups.Load() != 1 {
		t.Fatalf("relay failed: %d %d %d %d", w.Code, offers.Load(), attaches.Load(), hangups.Load())
	}
	if err := client.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: w.Body.String()}); err != nil {
		t.Fatal(err)
	}
	dc := receiveMediaValue(t, ready)
	if dc.SendText(rtcClosed) != nil || receiveMediaValue(t, data) != rtcClosed {
		t.Fatal("relay dropped final event")
	}
	record := sink.next()
	if record.Media == nil || record.Media.Seconds != 8.8 || record.Media.WebRTCTransport != "relay" || record.Media.WebRTCMode != "auto" || record.Media.WebRTCFallback != "control_unavailable" {
		t.Fatalf("invalid fallback evidence: %+v", record.Media)
	}
	h.Close()
	waitReleased(t, h)
	assertMediaHandlerReleased(t, h)
	sink.empty()
}

func TestAutoWebRTCSetupNeverReplaysRejectedOrUnreleasedCalls(t *testing.T) {
	for _, tc := range []struct {
		name                                             string
		initial, ws, releaseStatus, want, joins, cleanup int
	}{
		{"rejected", 403, 0, 0, 403, 0, 0},
		{"sideband denied", 200, 403, 204, 403, 1, 1},
		{"rate limited", 200, 429, 204, 429, 1, 1},
		{"cleanup failed", 200, 503, 503, 502, 2, 1},
		{"cleanup pending", 200, 501, 202, 502, 1, 1},
		{"ambiguous missing call", 200, 501, 404, 502, 1, 1},
		{"upgrade without session", 200, 101, 503, 502, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var creates, joins, hangups atomic.Int32
			h, sink := autoFixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == "GET":
					joins.Add(1)
					if tc.ws == 101 {
						conn := autoWS(t, w, r, `{"type":"error","error":{"code":"unavailable"}}`)
						if conn != nil {
							conn.Close()
						}
					} else {
						w.WriteHeader(tc.ws)
					}
				case strings.HasSuffix(r.URL.Path, "/hangup"):
					hangups.Add(1)
					w.WriteHeader(tc.releaseStatus)
				default:
					creates.Add(1)
					if tc.initial != 200 {
						w.WriteHeader(tc.initial)
						return
					}
					writeSidebandCall(w)
				}
			})
			useLocalHandlerMedia(t, h)
			w := callHandlerRequest(t, h, "/v1/live", "application/sdp", strings.NewReader(mediaClientOffer(t)))
			waitReleased(t, h)
			if w.Code != tc.want || creates.Load() != 1 || int(joins.Load()) != tc.joins || int(hangups.Load()) != tc.cleanup || w.Header().Get("Location") != "" {
				t.Fatalf("status %d creates %d joins %d cleanup %d", w.Code, creates.Load(), joins.Load(), hangups.Load())
			}
			if tc.initial >= 400 {
				r := sink.next()
				if !r.Failed || r.UpstreamStatusCode != tc.initial || r.Media == nil || r.Media.Status != "unknown" || r.Detail.TotalTokens != 0 {
					t.Fatal("a rejected offer must remain visible without fabricated usage")
				}
			}
			sink.empty()
		})
	}
}

func TestAutoWebRTCDuplicateIDCannotAttachOrHangup(t *testing.T) {
	var joins, hangups atomic.Int32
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
		joins.Add(1)
		conn := autoWS(t, w, r, autoGreeting)
		if conn == nil {
			return
		}
		defer conn.Close()
		_, _, _ = conn.ReadMessage()
	})
	autoCall(t, h)
	w := callHandlerRequest(t, h, "/v1/live", "application/sdp", strings.NewReader("v=0"))
	if w.Code != 503 || joins.Load() != 1 || hangups.Load() != 0 {
		t.Fatal("duplicate control reached prior session")
	}
	h.Close()
	if got := sink.next(); got.Media == nil || got.Media.Status != "unknown" {
		t.Fatal("invalid settlement on shutdown")
	}
	waitReleased(t, h)
}

func TestAutoWebRTCProjectUsesOneBillableOffer(t *testing.T) {
	var calls atomic.Int32
	original := mediaClientOffer(t)
	h, _, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		data, _ := readLiveEnvelope(r.Body)
		p, err := parseLiveSession(data)
		if err != nil || p.offer == original || p.offer == "" {
			t.Error("project did not start with relay")
		}
		w.WriteHeader(429)
	}, func(c *config.Config) { c.Codex.LiveMediaRelay.Mode = config.LiveMediaAuto })
	useLocalHandlerMedia(t, h)
	c, w := publicLiveRequest(t.Context(), publicLiveBody(t, original))
	h.HandleLiveSession(c)
	if w.Code != 429 || calls.Load() != 1 {
		t.Fatalf("unexpected result: %d, calls %d", w.Code, calls.Load())
	}
	assertMediaHandlerReleased(t, h)
}
