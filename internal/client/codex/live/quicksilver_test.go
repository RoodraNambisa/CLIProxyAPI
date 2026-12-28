package live

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func TestQuicksilverNewSession(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	for _, tc := range []struct{ query, model string }{
		{"?intent=quicksilver", "gpt-realtime-1.5"},
		{"?model=gpt-realtime-2.1&intent=quicksilver", "gpt-realtime-2.1"},
	} {
		t.Run(tc.model, func(t *testing.T) {
			_, _, endpoint, _ := newDirectLiveFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.RequestURI() != "/v1/realtime?model="+tc.model || r.Header.Get("OpenAI-Alpha") != "" {
					t.Errorf("unexpected handshake %s %q", r.URL, r.Header.Get("OpenAI-Alpha"))
				}
				if r.Header.Get("Voice-Session-Id") != "voice-1" || r.Header.Get("X-Codex-Turn-Metadata") != `{"thread_source":"cli"}` {
					t.Error("missing or unsafe voice metadata")
				}
				echoSideband(t, w, r)
			})
			headers := http.Header{"Authorization": {"Bearer fixture-caller"}, "Openai-Alpha": {realtimeAlphaV1}, "Voice-Session-Id": {"voice-1"}, "X-Codex-Turn-Metadata": {`{"thread_source":"cli","other":"omit"}`}}
			dialer := websocket.Dialer{Subprotocols: []string{"realtime"}}
			conn, resp, err := dialer.Dial("ws"+strings.TrimPrefix(endpoint, "http")+tc.query, headers)
			closeRealtimeResponse(resp)
			if err != nil {
				t.Fatal(err)
			}
			defer closeRealtimeSocket(conn)
			const initial = `{"type":"session.update","session":{"type":"quicksilver","instructions":"keep","audio":{"input":{"format":{"type":"audio/pcm","rate":24000}},"output":{"voice":"cove"}}}}`
			if err = conn.WriteMessage(websocket.TextMessage, []byte(initial)); err != nil {
				t.Fatal(err)
			}
			_, got, err := conn.ReadMessage()
			if err != nil || gjson.GetBytes(got, "session.type").Str != "realtime" || gjson.GetBytes(got, "session.audio.output.voice").Exists() || gjson.GetBytes(got, "session.audio.input.format.rate").Int() != 24000 || gjson.GetBytes(got, "session.instructions").Str != "keep" {
				t.Fatal("old session shape forwarded or lost audio settings", err)
			}
			for _, msg := range []string{`{"type":"session.created"}`, `{"type":"response.done"}`} {
				if err := conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
					t.Fatal(err)
				}
				if _, out, err := conn.ReadMessage(); err != nil || string(out) != msg {
					t.Fatalf("reply %s: %v", out, err)
				}
			}
		})
	}
}

func TestQuicksilverJoinKeepsCallAndOwner(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	var joins atomic.Int32
	h, _, _, _ := newLiveCallsFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			writeSidebandCall(w)
			return
		}
		joins.Add(1)
		if r.URL.Path != "/v1/live/call_sideband" || r.Header.Get("OpenAI-Alpha") != realtimeAlphaV2 {
			t.Errorf("lost negotiated transport: %v", r.URL)
		}
		echoSideband(t, w, r)
	})
	if w := callHandlerRequest(t, h, "/v1/live", "application/sdp", strings.NewReader("v=0")); w.Code != 200 {
		t.Fatal(w.Code)
	}
	base := serveSidebandFixture(t, h) + "/v1/realtime?"
	for _, tc := range []struct {
		query, caller string
		status        int
	}{
		{"call_id=call_sideband&intent=quicksilver", "other-caller", 404},
		{"call_id=call_sideband&intent=quicksilver&intent=quicksilver", "fixture-caller", 400},
		{"call_id=call_sideband&call_id=other", "fixture-caller", 400},
		{"call_id=call_sideband&model=gpt-realtime", "fixture-caller", 400},
		{"call_id=call_sideband&intent=transcription", "fixture-caller", 400},
		{"intent=quicksilver&call_id=", "fixture-caller", 400},
		{"intent=quicksilver&call_id=call_sideband", "fixture-caller", 101},
	} {
		conn, resp, err := liveTestDial(t, base+tc.query, tc.caller)
		closeRealtimeResponse(resp)
		if conn != nil {
			closeRealtimeSocket(conn)
		}
		if resp == nil || resp.StatusCode != tc.status || (err == nil) != (tc.status == 101) {
			t.Errorf("%s: got %v %v", tc.query, resp, err)
		}
	}
	if joins.Load() != 1 {
		t.Errorf("upstream joins %d", joins.Load())
	}
}

func TestVoiceHeadersDoNotCopyUnrelatedMetadata(t *testing.T) {
	for _, source := range []string{`{"thread_source":null}`, `{"thread_source":"` + strings.Repeat("x", 257) + `"}`, `{"thread_source":{"text":"omit"}}`, `{"thread_source":"cli"`, `{}`} {
		header := realtimeProtocolHeaders(http.Header{"Voice-Session-Id": {strings.Repeat("x", 260)}, "X-Codex-Turn-Metadata": {source}})
		if header.Get("Voice-Session-Id") != "" || header.Get("X-Codex-Turn-Metadata") != "" {
			t.Error("invalid metadata was forwarded")
		}
	}
}

func TestQuicksilverFragmentedInput(t *testing.T) {
	q := &quicksilverInput{}
	for _, raw := range []string{
		`{"type":"input_audio_buffer.append","audio":"` + strings.Repeat("A", 2*MaxLiveEnvelope) + `"}`,
		`{"event_id":"first","session":{"type":"realtime","audio":{"output":{"voice":"alloy"}}},"type":"session.update"}`,
		`{"data":"` + strings.Repeat("z", MaxLiveEnvelope) + `","type":"other"}`,
		`{"type":"response.create","response":{"instructions":"quicksilver"}}`,
	} {
		r, err := q.adapt(websocket.TextMessage, strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		if err != nil || !bytes.Equal(got, []byte(raw)) {
			t.Error("unrelated event changed")
		}
	}
	frame := `{"event_id":"second","session":{"type":"quicksilver","audio":{"output":{"voice":"marin"}}},"type":"session.update"}`
	r, err := q.adapt(websocket.TextMessage, iotest.OneByteReader(strings.NewReader(frame)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	if err != nil || gjson.GetBytes(got, "session.type").Str != "realtime" || gjson.GetBytes(got, "session.audio.output.voice").Str != "marin" {
		t.Fatal("supported voice changed")
	}
}

func TestQuicksilverOfferOnlyRemovesLegacyTypeFromLive(t *testing.T) {
	in := callPayload{contentType: "application/json", body: []byte(`{"sdp":"v=0","session":{"type":"quicksilver","instructions":"ok"}}`)}
	for _, id := range []string{"gpt-live-1.2", "gpt-live-1.1-codex", "gpt-realtime-1.5"} {
		out, err := in.withModel(id)
		if err != nil || gjson.GetBytes(out.body, "session.type").Exists() != (id == "gpt-realtime-1.5") || gjson.GetBytes(out.body, "session.instructions").Str != "ok" {
			t.Error("unexpected session shape", id)
		}
	}
}
