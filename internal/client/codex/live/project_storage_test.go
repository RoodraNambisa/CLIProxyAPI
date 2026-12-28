package live

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestProjectStoredSessionForksAndDownload(t *testing.T) {
	const original = "original_test"
	const prefix = "/gateway/v1/live/sessions"
	const forkStart = `{"type":"session.start","session":{"store":false}}`
	const closeFrame = `{"type":"session.closed","usage":{"seconds":1}}`
	wav := []byte("RIFF\x08\x00\x00\x00WAVEdata")
	remote := localMediaPeer(t, localMediaAPI(t))
	localMediaTrack(t, remote)
	var hits atomic.Int32
	h, cfg, id := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("Authorization") != "Bearer synthetic-project" {
			t.Error("wrong credential")
		}
		switch {
		case r.Method == "GET" && r.URL.Path == prefix+"/"+original+"/content":
			w.Header().Set("Set-Cookie", "synthetic")
			w.Header().Set("Content-Type", "audio/wav")
			_, _ = w.Write(wav)
		case r.Method == "POST" && r.URL.Path == prefix+"/"+original+"/fork":
			data, _ := io.ReadAll(r.Body)
			if gjson.GetBytes(data, "session.model").Exists() || gjson.GetBytes(data, "session.store").Bool() {
				t.Error("unexpected fork override")
			}
			if !gjson.GetBytes(data, "session.client.data_channel.allowed_client_events").IsArray() {
				t.Error("unrestricted data channel")
			}
			answer := publicLiveAnswer(t, r.Context(), remote, gjson.GetBytes(data, "transport.sdp").Str)
			payload, _ := marshalLiveSession(map[string]string{"id": "forked_rtc"}, answer)
			w.WriteHeader(201)
			_, _ = w.Write(payload)
		case r.Method == "GET" && (r.URL.Path == prefix || r.URL.Path == prefix+"/"+original+"/fork"):
			ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer closeRealtimeSocket(ws)
			_, body, err := ws.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			sessionID := original
			if r.URL.Path != prefix {
				if string(body) != forkStart {
					t.Errorf("unexpected WS fork %s", body)
				}
				sessionID = "forked_ws"
			} else if !gjson.GetBytes(body, "session.store").Bool() {
				t.Error("missing storage consent")
			}
			_ = ws.WriteMessage(websocket.TextMessage, []byte(strings.Replace(projectAck, "test-live", sessionID, 1)))
			_ = ws.WriteMessage(websocket.TextMessage, []byte(closeFrame))
		default:
			t.Error("unexpected route")
			w.WriteHeader(404)
		}
	})
	const start = `{"type":"session.start","session":{"model":"gpt-live-1.2","store":true}}`
	ws := openProjectSocket(t, h, "")
	projectWrite(t, ws, start)
	if !strings.Contains(projectRead(t, ws), "invalid_live_request") || hits.Load() != 0 {
		t.Fatal("storage must be opt-in")
	}
	cfg.Multimedia.LiveStorage = true
	h.UpdateConfig(cfg)
	ws = openProjectSocket(t, h, "")
	projectWrite(t, ws, start)
	if !strings.Contains(projectRead(t, ws), original) || projectRead(t, ws) != closeFrame {
		t.Fatal("wrong stored session")
	}
	assertPublicLiveReleased(t, h)
	download := func(owner string, want int) {
		t.Helper()
		c, w := publicLiveRequest(t.Context(), nil)
		c.Request.Method = http.MethodGet
		c.Set("apiKey", owner)
		c.Params = gin.Params{{Key: "session_id", Value: original}}
		h.HandleProjectContent(c)
		if w.Code != want {
			t.Fatalf("got %d want %d %.120s", w.Code, want, w.Body.String())
		}
		if want == 200 && (!bytes.Equal(w.Body.Bytes(), wav) || w.Header().Get("Set-Cookie") != "" || w.Header().Get("Cache-Control") != "private, no-store") {
			t.Fatal("invalid recording delivery")
		}
	}
	download("different-caller", 404)
	download("live-caller", 200)
	ws = projectTestSocket(t, "/v1/live/sessions/"+original+"/fork?cpa_channel=project", func(c *gin.Context) {
		c.Params = gin.Params{{Key: "session_id", Value: original}}
		h.HandleProjectForkWebsocket(c)
	})
	projectWrite(t, ws, forkStart)
	if !strings.Contains(projectRead(t, ws), "forked_ws") || projectRead(t, ws) != closeFrame {
		t.Fatal("invalid socket fork")
	}
	assertPublicLiveReleased(t, h)
	body, _ := marshalLiveSession(map[string]bool{"store": false}, mediaClientOffer(t))
	c, w := publicLiveRequest(t.Context(), body)
	c.Params = gin.Params{{Key: "session_id", Value: original}}
	h.HandleProjectForkWebRTC(c)
	if w.Code != 201 || !strings.Contains(w.Body.String(), "forked_rtc") {
		t.Fatalf("invalid RTC fork %d %.128s", w.Code, w.Body.String())
	}
	owner, _ := requestCallOwner(c)
	if h.archive.lookup("forked_ws", owner) != nil || h.archive.lookup("forked_rtc", owner) != nil {
		t.Fatal("stored an opted-out fork")
	}
	prior := h.archive.lookup(original, owner)
	if prior == nil || prior.authID != id || prior.meter != nil || prior.key == original {
		t.Fatal("archive should only retain admission metadata")
	}
	// An unrelated credential version cannot inherit this ownership proof.
	a, _ := h.manager.GetByID(id)
	replacement := a.CloneWithoutRuntimeInstance()
	replacement.Attributes["api_key"] = "new-synthetic-project"
	changed := *cfg
	entry := cfg.OpenAICompatibility[0]
	entry.APIKeyEntries = []config.OpenAICompatibilityAPIKey{cfg.OpenAICompatibility[0].APIKeyEntries[0]}
	entry.APIKeyEntries[0].APIKey = replacement.Attributes["api_key"]
	changed.OpenAICompatibility = []config.OpenAICompatibility{entry}
	changed.IndexAPICredentials()
	h.manager.SetConfig(&changed)
	installed, err := h.manager.Register(t.Context(), replacement)
	if err != nil || installed.RuntimeInstanceID() == prior.instance {
		t.Fatal("fixture did not rotate the credential", err)
	}
	h.manager.RefreshSchedulerEntry(id)
	download("live-caller", 503)
	if hits.Load() != 4 {
		t.Errorf("expected four authorized requests, got %d", hits.Load())
	}
}

func TestProjectInstantConnectAndRenewal(t *testing.T) {
	var hits atomic.Int32
	var answers [2]string
	offers := [2]string{mediaClientOffer(t), mediaClientOffer(t)}
	for i, offer := range offers {
		peer := localMediaPeer(t, localMediaAPI(t))
		localMediaTrack(t, peer)
		answers[i] = publicLiveAnswer(t, t.Context(), peer, offer)
	}
	h, cfg, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if r.Header.Get("Authorization") != "Bearer synthetic-project" || r.Method != "POST" {
			t.Error("wrong ticket identity")
		}
		data, _ := io.ReadAll(r.Body)
		if gjson.GetBytes(data, "session.model").Str != auth.OpenAILiveModel {
			t.Error("missing session")
			return
		}
		path := "/gateway/v1/live/connections"
		if n > 1 {
			path += "/ticket1"
		}
		if r.URL.Path != path {
			t.Errorf("invalid ticket route %s", r.URL.Path)
		}
		now := time.Now().Unix()
		if n == 2 {
			_, _ = fmt.Fprintf(w, `{"id":"ticket1","expires_at":%d,"hidden":"test"}`, now+90)
			return
		}
		idx := 0
		if n > 2 {
			idx = 1
		}
		w.WriteHeader(201)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": fmt.Sprintf("ticket%d", idx+1), "expires_at": now + 60, "transport": map[string]string{"type": "webrtc", "sdp": answers[idx]}, "hidden": "test"})
	})
	request := func(owner, id string, idx, expected int) {
		t.Helper()
		c, w := publicLiveRequest(t.Context(), publicLiveBody(t, offers[idx]))
		c.Set("apiKey", owner)
		c.Params = gin.Params{{Key: "connection_id", Value: id}}
		h.HandleProjectConnection(c)
		if w.Code != expected {
			t.Fatalf("ticket expected %d got %d %.120s", expected, w.Code, w.Body.String())
		}
		if expected == 200 || expected == 201 {
			if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "hidden") {
				t.Fatal("ticket response disclosure")
			}
			if gjson.GetBytes(w.Body.Bytes(), "transport.sdp").Exists() != (expected == 201) {
				t.Fatal("replaced SDP on a ticket extension")
			}
		}
	}
	request("live-caller", "", 0, 404)
	cfg.Multimedia.LiveConnections = true
	h.UpdateConfig(cfg)
	request("live-caller", "", 0, 201)
	request("other", "ticket1", 1, 404)
	request("live-caller", "ticket1", 1, 200)
	request("live-caller", "ticket1", 1, 201)
	request("live-caller", "ticket1", 1, 404)
	cfg.Codex.LiveMediaRelay.Mode = config.LiveMediaRelay
	h.UpdateConfig(cfg)
	request("live-caller", "", 1, 409)
	if hits.Load() != 3 {
		t.Fatal("unexpected ticket creation")
	}
}

func TestProjectTicketIdentityAndExpiry(t *testing.T) {
	s := &projectReferences{}
	defer s.close()
	owner := callOwner{1}
	first := &projectReference{key: "id", instance: "id-1", owner: owner}
	if s.replaceTicket(nil, first, time.Now().Add(time.Minute)) != nil {
		t.Fatal("ticket unavailable")
	}
	ref, busy := s.claim("id", owner)
	if ref != first || busy {
		t.Fatal("first claim")
	}
	if other, busy := s.claim("id", owner); !busy || other != nil {
		t.Fatal("duplicate refresh allowed")
	}
	if other, busy := s.claim("id", callOwner{2}); busy || other != nil {
		t.Fatal("cross-owner query")
	}
	s.releaseTicket(first)
	first, _ = s.claim("id", owner)
	first.expires = time.Now().Add(-time.Second)
	s.releaseTicket(first)
	if other, _ := s.claim("id", owner); other != nil {
		t.Fatal("expired ticket restored")
	}
}
