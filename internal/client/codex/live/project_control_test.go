package live

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

func projectAttachServer(t *testing.T, h *Handler) string {
	t.Helper()
	router := gin.New()
	router.GET("/v1/live/sessions/:session_id/attach", func(c *gin.Context) {
		c.Set("apiKey", strings.TrimPrefix(c.GetHeader("Authorization"), "Bearer "))
		c.Set("accessProvider", sdkaccess.DefaultAccessProviderName)
		h.HandleProjectAttach(c)
	})
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	return srv.URL + liveRoutePath + "/live_call/attach"
}

func TestProjectAttachAndControlRecovery(t *testing.T) {
	for _, mode := range []string{"manual", "automatic", "reconnect", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			const snapshot = `{"type":"session.usage.updated","event_id":"ev1","usage":{"seconds":3}}`
			const final = `{"type":"session.closed","event_id":"ev2","usage":{"seconds":9,"standby_seconds":1}}`
			const closeEvent = `{"type":"session.close"}`
			var offers, dials atomic.Int32
			offer := mediaClientOffer(t)
			remote := localMediaPeer(t, localMediaAPI(t))
			localMediaTrack(t, remote)
			h, _, id := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer synthetic-project" || r.Header.Get("Cookie") != "" {
					t.Error("wrong outbound identity")
				}
				if r.Method == http.MethodPost {
					offers.Add(1)
					data, _ := readLiveEnvelope(r.Body)
					p, err := parseLiveSession(data)
					if err != nil || p.offer != offer {
						t.Error("unexpected direct offer")
					}
					answer := publicLiveAnswer(t, r.Context(), remote, p.offer)
					body, _ := marshalLiveSession(map[string]string{"id": "live_call"}, answer)
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write(body)
					return
				}
				if r.URL.RequestURI() != "/gateway/v1/live/sessions/live_call/attach" {
					t.Errorf("attach %s", r.URL)
				}
				i := dials.Add(1)
				if mode == "unavailable" {
					w.WriteHeader(501)
					return
				}
				peer, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer closeRealtimeSocket(peer)
				_ = peer.WriteMessage(websocket.TextMessage, []byte(snapshot))
				if mode == "reconnect" && i == 1 {
					return
				}
				if mode != "reconnect" {
					_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
					if _, cmd, err := peer.ReadMessage(); err != nil || string(cmd) != closeEvent {
						t.Errorf("missing session.close: %s %v", cmd, err)
						return
					}
				}
				_ = peer.WriteMessage(websocket.TextMessage, []byte(final))
			}, func(cfg *config.Config) {
				if mode != "manual" {
					cfg.Codex.LiveMediaRelay.Mode = config.LiveMediaAuto
				}
			})
			selected, _ := h.manager.GetByID(id)
			if mode != "manual" {
				h.projectControl.remember(selected, true)
			}
			sink := observeUsage(t, h)
			c, rec := publicLiveRequest(t.Context(), publicLiveBody(t, offer))
			h.HandleLiveSession(c)
			if rec.Code != 201 {
				t.Fatalf("offer %d %s", rec.Code, rec.Body.String())
			}
			if mode == "manual" {
				assertPublicLiveReleased(t, h)
			}
			if mode == "unavailable" {
				if h.projectControl.supports(selected) {
					t.Error("unsupported attach not remembered")
				}
				h.Close()
				if got := sink.next(); got.Media == nil || got.Media.Status != "unknown" || offers.Load() != 1 || dials.Load() != 1 {
					t.Error("failed attach repeated offer or inferred usage")
				}
				return
			}
			if mode != "reconnect" {
				url := projectAttachServer(t, h)
				wrong, resp, err := liveTestDial(t, url, "other-caller")
				closeRealtimeResponse(resp)
				if wrong != nil || err == nil || resp == nil || resp.StatusCode != 404 {
					t.Fatal("cross-caller join")
				}
				peer, resp, err := liveTestDial(t, url, "live-caller")
				closeRealtimeResponse(resp)
				if err != nil {
					t.Fatalf("sideband handshake: %v %v", resp, err)
				}
				defer closeRealtimeSocket(peer)
				_ = peer.SetReadDeadline(time.Now().Add(4 * time.Second))
				duplicate, resp, err := liveTestDial(t, url, "live-caller")
				closeRealtimeResponse(resp)
				if duplicate != nil || err == nil || resp == nil || resp.StatusCode != 409 {
					t.Fatal("duplicate join")
				}
				projectWrite(t, peer, closeEvent)
				evt := projectRead(t, peer)
				if evt == snapshot {
					evt = projectRead(t, peer)
				}
				if evt != final {
					t.Fatalf("lost terminal %s", evt)
				}
			}
			r := sink.next()
			if r.Media == nil || r.Media.Seconds != 9 || r.Media.ActiveSeconds != 8 || !r.Media.Project {
				t.Fatalf("inconsistent meter: %+v", r.Media)
			}
			if mode == "reconnect" {
				if dials.Load() != 2 || r.Media.WebRTCReconnects != 1 {
					t.Errorf("bad reattach %d %+v", dials.Load(), r.Media)
				}
			} else if dials.Load() != 1 {
				t.Errorf("duplicate sideband: %d", dials.Load())
			}
			if offers.Load() != 1 {
				t.Error("duplicated billable offer")
			}
			assertPublicLiveReleased(t, h)
			sink.empty()
		})
	}
}
func TestProjectReplayUsageDeduplication(t *testing.T) {
	s, sink := usageFixture(t)
	s.project = true
	for _, evt := range []string{
		`{"type":"session.started","event_id":"hello"}`, `{"type":"session.paused","event_id":"p1"}`,
		`{"type":"session.resumed","event_id":"p2"}`, `{"type":"session.paused","event_id":"p1"}`,
		`{"type":"session.input_audio.append","audio":"AQID"}`, `{"type":"session.output_audio.delta","delta":"AQID"}`,
	} {
		s.observe([]byte(evt))
	}
	if !s.pausedAt.IsZero() || len(s.events.ids) != 3 {
		t.Fatalf("late replay changed state")
	}
	s.observe([]byte(`{"type":"session.closed","usage":{"seconds":2}}`))
	s.finish()
	if got := sink.next(); got.Media == nil || got.Media.Seconds != 2 {
		t.Error("missing final usage")
	}
	sink.empty()
}
