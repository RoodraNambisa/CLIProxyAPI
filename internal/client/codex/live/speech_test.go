package live

import (
	"encoding/base64"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func speechUpdate(model string) string {
	return `{"type":"session.update","session":{"type":"transcription","audio":{"input":{"transcription":{"model":"` + model + `"}}}}}`
}

func TestSpeechDirectRoutesAndUsage(t *testing.T) {
	const transcript = `{"type":"conversation.item.input_audio_transcription.completed","item_id":"one","content_index":0,"usage":{"seconds":4}}`
	const translate = "/translations?model=gpt-realtime-translate"
	for _, tc := range []struct {
		model, query, path, frame string
		events                    []string
		seconds                   float64
		status                    string
	}{
		{"gpt-live-transcribe", "?intent=transcription", "?intent=transcription", speechUpdate("gpt-live-transcribe"), []string{transcript, transcript, strings.Replace(transcript, "one", "two", 1)}, 8, "reported"},
		{"gpt-realtime-whisper", "?intent=transcription", "?intent=transcription", speechUpdate("gpt-realtime-whisper"), []string{transcript}, 4, "reported"},
		{"gpt-realtime-translate", translate, translate, `{"type":"session.input_audio_buffer.append","audio":"` + base64.StdEncoding.EncodeToString(make([]byte, 48000)) + `"}`, []string{`{"type":"session.closed"}`}, 1, "estimated"},
	} {
		t.Run(tc.model, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Codex.LiveEnabled = true
			h, _, endpoint, _ := newDirectLiveFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.RequestURI() != "/v1/realtime"+tc.path {
					t.Errorf("unexpected upstream URI %s", r.URL.RequestURI())
				}
				up := websocket.Upgrader{}
				conn, err := up.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer closeRealtimeSocket(conn)
				_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				if _, p, err := conn.ReadMessage(); err != nil || string(p) != tc.frame {
					t.Errorf("invalid forwarded frame: %v", err)
					return
				}
				for _, evt := range tc.events {
					if err := conn.WriteMessage(websocket.TextMessage, []byte(evt)); err != nil {
						t.Error(err)
						return
					}
				}
			})
			sink := observeUsage(t, h)
			conn, resp, err := liveTestDial(t, endpoint+tc.query, "fixture-caller")
			closeRealtimeResponse(resp)
			if err != nil {
				t.Fatal(err)
			}
			defer closeRealtimeSocket(conn)
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, []byte(tc.frame)); err != nil {
				t.Fatal(err)
			}
			for _, evt := range tc.events {
				if _, p, err := conn.ReadMessage(); err != nil || string(p) != evt {
					t.Fatalf("missing speech event: %v", err)
				}
			}
			r := sink.next()
			if r.Model != tc.model || r.Media == nil || r.Media.Kind != "speech" || r.Media.Status != tc.status || r.Media.Seconds != tc.seconds {
				t.Fatalf("got %s %+v", r.Model, r.Media)
			}
		})
	}
}

func TestSpeechRejectMismatchedEndpoint(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	_, _, endpoint, _ := newDirectLiveFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream connection") })
	for _, query := range []string{"?intent=transcription&model=gpt-realtime", "?model=gpt-realtime-translate", "/translations?model=gpt-live-transcribe", "?intent=transcription&call_id=fixture", "?intent=transcription&intent=other"} {
		conn, resp, err := liveTestDial(t, endpoint+query, "fixture-caller")
		closeRealtimeResponse(resp)
		if err == nil || resp == nil || resp.StatusCode != 400 {
			if conn != nil {
				conn.Close()
			}
			t.Errorf("accepted or unexpected rejection %s: %v", query, err)
		}
	}
}

func TestTranscriptionModelBinding(t *testing.T) {
	in := transcriptionInput{model: "a", requested: "a", allow: func(id string) bool { return id == "b" }}
	meter := &sessionUsage{}
	for _, tc := range []struct {
		frame string
		valid bool
	}{
		{`{"type":"input_audio_buffer.commit"}`, false},
		{speechUpdate("other"), false},
		{strings.Replace(speechUpdate("a"), `"model":"a"`, `"model":"a","model":"b"`, 1), false},
		{speechUpdate("b"), true},
		{speechUpdate("a"), false},
		{`{"type":"input_audio_buffer.append","audio":"AA=="}`, true},
	} {
		if _, err := in.check(websocket.TextMessage, strings.NewReader(tc.frame), meter); (err == nil) != tc.valid {
			t.Fatalf("frame %s: %v", tc.frame, err)
		}
	}
	if meter.base.Model != "b" {
		t.Fatal("incorrect billing model")
	}
}

func TestSpeechUsageEvidence(t *testing.T) {
	var frame usageFrame
	meter := &sessionUsage{speech: &speechUsage{}}
	_, _ = frame.Write([]byte(`{"type":"conversation.item.input_audio_transcription.completed",`))
	_, _ = frame.Write(make([]byte, mediaDataMessageMaxSize))
	frame.complete(meter)
	if !meter.speech.partial {
		t.Fatal("oversized completion did not mark a gap")
	}
	s := &speechUsage{}
	s.sent([]byte(`{"type":"session.input_audio_buffer.append","audio":"!!!!"}`))
	if s.media().Status != "unknown" {
		t.Fatal("invalid audio counted")
	}
	s.sent([]byte(`{"type":"session.input_audio_buffer.append","audio":"AAA="}`))
	if s.media().Status != "partial" {
		t.Fatal("estimate missing gap marker")
	}
	s.observe([]byte(`{"type":"session.closed","usage":{"audio_duration_ms":9500}}`))
	if m := s.media(); m.Status != "reported" || m.Seconds != 9.5 {
		t.Fatalf("final report not preferred: %+v", m)
	}
}

func TestSpeechClosureAndTokenEvidenceAreIndependent(t *testing.T) {
	m, sink := usageFixture(t)
	m.speech = &speechUsage{}
	m.rtc = webRTCUsage{mode: "auto", automatic: true}
	const partial = `{"type":"conversation.item.input_audio_transcription.completed","item_id":"one","usage":{"type":"tokens","input_tokens":12,"input_token_details":{"text_tokens":2,"audio_tokens":10},"output_tokens":3,"total_tokens":15}}`
	m.observe([]byte(partial))
	m.observe([]byte(strings.Replace(partial, `"item_id"`, `"content_index":0,"item_id"`, 1)))
	m.observe([]byte(`{"type":"session.closed"}`))
	if !m.upstreamClosed() {
		t.Fatal("closed session must not be reattached even if no usage was reported")
	}
	m.finish()
	r := sink.next()
	if r.Media == nil || r.Media.Status != "unknown" || r.Media.WebRTCGap != "no_usage" || r.Detail.TotalTokens != 15 || r.Detail.AudioInputTokens == nil || *r.Detail.AudioInputTokens != 10 {
		t.Fatal("inferred duration or double counted transcript")
	}
	var s speechUsage
	s.observe([]byte(partial))
	s.observe([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"one","usage":{"seconds":4}}`))
	s.observe([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"two","usage":{"seconds":5}}`))
	s.observe([]byte(strings.Replace(partial, "one", "two", 1)))
	if s.tokens.TotalTokens != 30 || s.media().Seconds != 9 || s.media().Status != "reported" {
		t.Fatal("complementary evidence lost")
	}
}
