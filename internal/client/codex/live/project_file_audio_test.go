package live

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

func audioForm(t *testing.T, file []byte, models ...string) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	upload, err := w.CreateFormFile("file", "personal-session.m4a")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = upload.Write(file)
	_ = w.WriteField("language", "zh")
	for _, m := range models {
		_ = w.WriteField("model", m)
	}
	_ = w.Close()
	c, resp := publicLiveRequest(t.Context(), b.Bytes())
	c.Request.Header.Set("Content-Type", w.FormDataContentType())
	return c, resp
}

func TestProjectFileAudio(t *testing.T) {
	file := bytes.Repeat([]byte("test"), 1<<16)
	for _, test := range []struct {
		model, path, kind, body, status string
		stream                          bool
	}{
		{"gpt-transcribe", "transcriptions", "application/json", `{"text":"result","usage":{"type":"duration","seconds":8}}`, "reported", false},
		{"gpt-4o-mini-transcribe", "transcriptions", "text/event-stream", "data: {\"type\":\"transcript.text.delta\",\"delta\":\"answer\"}\r\n\r\ndata: {\"type\":\"transcript.text.done\",\r\ndata: \"usage\":{\"input_tokens\":4,\"output_tokens\":3,\"input_token_details\":{\"audio_tokens\":3,\"text_tokens\":1}}}\r\n\r\n", "reported", true},
		{"whisper-1", "translations", "text/plain", "sample", "unknown", false},
		{"tts-1", "speech", "audio/mpeg", "synthetic", "estimated", false},
		{"gpt-4o-mini-tts", "speech", "text/event-stream", "data: {\"type\":\"speech.audio.done\",\"usage\":{\"input_tokens\":3,\"output_tokens\":12}}\n\n", "reported", true},
	} {
		t.Run(test.model, func(t *testing.T) {
			var hits atomic.Int32
			h, _, _ := mediaFixture(t, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.URL.RequestURI() != "/gateway/v1/audio/"+test.path || r.ContentLength <= 0 || r.Header.Get("Authorization") != "Bearer synthetic-project" || r.Header.Get("Cookie") != "" {
					t.Error("wrong audio request")
				}
				if test.path != "speech" {
					if r.ParseMultipartForm(1<<20) != nil || r.FormValue("model") != test.model || r.FormValue("language") != "zh" {
						t.Error("lost audio options")
					}
					f, meta, err := r.FormFile("file")
					if err != nil {
						t.Error(err)
						return
					}
					data, _ := io.ReadAll(f)
					_ = f.Close()
					if meta.Filename != "audio.m4a" || !bytes.Equal(data, file) {
						t.Error("wrong audio data or disclosed original name")
					}
				}
				w.Header().Set("Content-Type", test.kind)
				w.Header().Set("Set-Cookie", "upstream")
				_, _ = io.WriteString(w, test.body)
			}, test.path == "speech", "direct", test.model)
			sink := observeUsage(t, h)
			c, w := audioForm(t, file, test.model)
			switch test.path {
			case "speech":
				c, w = publicLiveRequest(t.Context(), []byte(`{"input":"好呀!","voice":"alloy","model":"`+test.model+`"}`))
				c.Set("accessMetadata", map[string]string{sdkaccess.MetadataAllowedProviders: "codex"})
				h.HandleAudioSpeech(c)
			case "transcriptions":
				h.HandleAudioTranscriptions(c)
			default:
				h.HandleAudioTranslations(c)
			}
			if hits.Load() != 1 || w.Code != 200 || w.Body.String() != test.body || w.Header().Get("Set-Cookie") != "" || w.Flushed != test.stream {
				t.Fatalf("invalid proxy result %d %.100s", w.Code, w.Body.String())
			}
			r := sink.next()
			if r.Media == nil || !r.Media.Project || r.Media.Status != test.status || r.Stream != test.stream || r.Failed || r.Model != test.model || !strings.HasSuffix(r.UpstreamTarget, "/audio/"+test.path) {
				t.Fatalf("bad usage %+v", r.Media)
			}
			if test.model == "tts-1" && r.Media.InputCharacters != 3 || test.model == "gpt-transcribe" && r.Media.Seconds != 8 || test.stream && r.Detail.TotalTokens == 0 {
				t.Error("missing quantity")
			}
		})
	}
}

func TestProjectFileSelectionAndFailure(t *testing.T) {
	var hits atomic.Int32
	h, cfg, _ := mediaFixture(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if strings.HasSuffix(r.URL.Path, "/speech") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"speech.audio.delta\"}\n\n")
			return
		}
		w.Header().Set("Location", "https://example.invalid/private")
		w.WriteHeader(307)
		_, _ = io.WriteString(w, "private")
	}, false, config.LiveMediaDirect, "gpt-transcribe", "gpt-4o-mini-tts")
	sink := observeUsage(t, h)
	for _, models := range [][]string{{}, {"unknown"}, {"gpt-transcribe", "gpt-transcribe"}, {"tts-1"}} {
		c, w := audioForm(t, []byte{1}, models...)
		h.HandleAudioTranscriptions(c)
		if w.Code != 400 {
			t.Fatalf("expected invalid model %d", w.Code)
		}
	}
	if hits.Load() != 0 {
		t.Fatal("dispatched invalid request")
	}
	c, w := audioForm(t, []byte{1}, "gpt-transcribe")
	h.HandleAudioTranscriptions(c)
	if w.Code != 502 || strings.Contains(w.Body.String(), "private") || w.Header().Get("Location") != "" || hits.Load() != 1 || !sink.next().Failed {
		t.Fatal("redirect exposure")
	}
	c, _ = publicLiveRequest(t.Context(), []byte(`{"model":"gpt-4o-mini-tts","input":"hi","voice":"alloy"}`))
	h.HandleAudioSpeech(c)
	if r := sink.next(); !r.Failed || r.Media.Status != "unknown" {
		t.Fatal("incomplete SSE marked successful")
	}
	cfg.Multimedia.Audio = false
	h.UpdateConfig(cfg)
	c, w = audioForm(t, []byte{1}, "gpt-transcribe")
	h.HandleAudioTranscriptions(c)
	if w.Code != 404 || hits.Load() != 2 {
		t.Fatal("audio still enabled")
	}
}

func TestProjectAudioSSESampling(t *testing.T) {
	event := "data: {\"type\":\"transcript.text.done\",\"usage\":{\"seconds\":5}}\r\n\r\n"
	a := audioEvidence{stream: true}
	_, _ = a.Write(bytes.Repeat([]byte{' '}, audioSampleLimit+1))
	_, _ = a.Write([]byte("\r\n\r\n"))
	for _, x := range []byte(event) {
		_, _ = a.Write([]byte{x})
	}
	if !a.terminal || a.seconds != 5 || a.failed || a.skipped {
		t.Fatal("missed split completion")
	}
}

func TestProjectRealtimeInputAuthorization(t *testing.T) {
	s := realtimeSelection{model: "gpt-realtime-2.1", protocol: "realtime"}
	for _, body := range []string{
		`{"type":"session.update","session":{"model":"other"}}`,
		`{"type":"session.update","session":{"model":"other","model":"gpt-realtime-2.1"}}`,
		`{"type":"response.create","response":{"model":"other"}}`,
		`{"type":"session.update","session":{"audio":{"input":{"transcription":{"model":"gpt-live-transcribe"}}}}}`,
		`{"type":"session.update","session":{"type":"transcription"}}`,
		`{"type":"session.start"}`,
	} {
		if s.allows([]byte(body), nil) {
			t.Fatal("unapproved protocol change")
		}
	}
	if !s.allows([]byte(`{"type":"session.update","session":{"audio":{"input":{"transcription":{"model":"gpt-live-transcribe"}}}}}`), func(m string) bool { return m == "gpt-live-transcribe" }) {
		t.Fatal("same-project transcription rejected")
	}
}

func BenchmarkProjectAudioAppend(b *testing.B) {
	data := []byte(`{"type":"input_audio_buffer.append","audio":"` + strings.Repeat("A", 3200) + `"}`)
	s := realtimeSelection{model: "gpt-realtime-2.1", protocol: "realtime"}
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		if !s.allows(data, nil) {
			b.FailNow()
		}
	}
}

func BenchmarkProjectStageUpload(b *testing.B) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	stream, _ := w.CreateFormFile("file", "audio.m4a")
	_, _ = stream.Write(make([]byte, 10<<20))
	_ = w.WriteField("model", "gpt-transcribe")
	_ = w.Close()
	b.ReportAllocs()
	b.SetBytes(int64(buf.Len()))
	for b.Loop() {
		if _, _, s := stageProjectAudio(bytes.NewReader(buf.Bytes()), w.Boundary(), io.Discard); s != 0 {
			b.FailNow()
		}
	}
}
