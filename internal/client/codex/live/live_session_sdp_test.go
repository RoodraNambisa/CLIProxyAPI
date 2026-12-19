package live

import (
	"net/http"
	"strings"
	"testing"
)

func TestPublicLiveAudioDirections(t *testing.T) {
	raw := mediaClientOffer(t)
	if !strings.Contains(raw, "a=sendrecv\r\n") {
		t.Fatal("missing audio direction in fixture")
	}
	direction := func(sdp, value string) string {
		return strings.Replace(sdp, "a=sendrecv\r\n", value, 1)
	}
	answer := strings.ReplaceAll(raw, "a=setup:actpass", "a=setup:active")
	for _, tc := range []struct {
		offer, answer string
		accept        bool
	}{
		{"sendonly", "recvonly", true}, {"recvonly", "sendonly", true},
		{"sendrecv", "sendonly", true}, {"sendrecv", "recvonly", true},
		{"sendonly", "sendonly", false}, {"recvonly", "recvonly", false},
		{"sendonly", "sendrecv", false}, {"recvonly", "sendrecv", false},
		{"sendrecv", "inactive", false}, {"sendrecv", "sendonly\r\na=recvonly", false},
	} {
		offer, ok := parseLiveSDP(direction(raw, "a="+tc.offer+"\r\n"), nil)
		if !ok {
			t.Fatalf("rejected %s offer", tc.offer)
		}
		if _, ok := parseLiveSDP(direction(answer, "a="+tc.answer+"\r\n"), offer); ok != tc.accept {
			t.Errorf("offer %q answer %q accepted=%v", tc.offer, tc.answer, ok)
		}
	}
	if _, ok := parseLiveSDP(direction(raw, "a=sendonly\r\na=recvonly\r\n"), nil); ok {
		t.Error("accepted conflicting audio offer")
	}
	session := strings.Replace(raw, "m=audio", "a=sendonly\r\nm=audio", 1)
	offer, ok := parseLiveSDP(direction(session, ""), nil)
	if !ok {
		t.Fatal("rejected session-level direction")
	}
	if _, ok := parseLiveSDP(direction(answer, ""), offer); ok {
		t.Error("default sendrecv answer conflicts with inherited sendonly")
	}
	offer, ok = parseLiveSDP(session, nil)
	if !ok {
		t.Fatal("rejected media-level override")
	}
	if _, ok := parseLiveSDP(direction(answer, ""), offer); !ok {
		t.Error("media-level sendrecv did not override session direction")
	}
}

func TestPublicLiveDirectH264Level(t *testing.T) {
	raw := localVideoOffer(t)
	remote := localMediaPeer(t, localVideoAPI(t, "1"))
	localMediaTrack(t, remote)
	answer := publicLiveAnswer(t, t.Context(), remote, raw)
	if !strings.Contains(answer, "42e01f") {
		t.Fatal("missing H.264 profile in answer")
	}
	offer, ok := parseLiveSDP(raw, nil)
	if !ok {
		t.Fatal("invalid test offer")
	}
	for _, tc := range []struct {
		profile string
		accept  bool
	}{
		{"42e01f", true}, {"42E01E", true}, {"42e000", false}, {"42e01d", false},
		{"64001e", false}, {"42001e", false},
	} {
		if _, ok := parseLiveSDP(strings.Replace(answer, "42e01f", tc.profile, 1), offer); ok != tc.accept {
			t.Errorf("answer profile-level-id %s accepted=%v", tc.profile, ok)
		}
	}
	differentMode := strings.Replace(answer, "packetization-mode=1", "packetization-mode=0", 1)
	if _, ok := parseLiveSDP(strings.Replace(differentMode, "42e01f", "42e01e", 1), offer); ok {
		t.Error("a lower H.264 level cannot change packetization mode")
	}
	lower := strings.Replace(answer, "profile-level-id=42e01f", "profile-level-id=42e01e", 1)
	h, _, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, _ *http.Request) {
		response, _ := marshalLiveSession(map[string]string{"id": "lower-level"}, lower)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(response)
	})
	c, rec := publicLiveRequest(t.Context(), publicLiveBody(t, raw))
	h.HandleLiveSession(c)
	_, result, valid := liveSessionAnswer(rec.Body.Bytes())
	if rec.Code != http.StatusCreated || !valid || result != lower {
		t.Fatalf("direct session did not deliver negotiated level, status=%d", rec.Code)
	}
	assertPublicLiveReleased(t, h)
}
