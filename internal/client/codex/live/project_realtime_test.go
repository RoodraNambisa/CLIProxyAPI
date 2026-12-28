package live

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

func mediaFixture(t *testing.T, upstream http.HandlerFunc, codex bool, mode string, models ...string) (*Handler, *config.Config, string) {
	t.Helper()
	h, cfg, id := publicLiveFixture(t, mode == config.LiveMediaRelay, upstream, func(c *config.Config) {
		c.Multimedia.Realtime = true
		c.Multimedia.Audio = true
		c.Codex.LiveMediaRelay.Mode = mode
		if codex {
			enableCodexProjectFixture(c)
		}
		for _, m := range models {
			if codex {
				c.CodexKey[0].Models = append(c.CodexKey[0].Models, config.CodexModel{Name: m})
			} else {
				c.OpenAICompatibility[0].Models = append(c.OpenAICompatibility[0].Models, config.OpenAICompatibilityModel{Name: m})
			}
		}
	})
	a, _ := h.manager.GetByID(id)
	var infos []*registry.ModelInfo
	for _, m := range models {
		infos = append(infos, &registry.ModelInfo{ID: m})
	}
	registry.GetGlobalRegistry().RegisterClient(id, a.ExecutionProvider(), infos)
	h.manager.RefreshSchedulerEntry(id)
	return h, cfg, id
}

func projectTestSocket(t *testing.T, path string, handler gin.HandlerFunc) *websocket.Conn {
	t.Helper()
	e := gin.New()
	e.GET("/*path", func(c *gin.Context) {
		c.Set("apiKey", "live-caller")
		c.Set("accessProvider", sdkaccess.DefaultAccessProviderName)
		MediaRoute(handler, func(c *gin.Context) { c.AbortWithStatus(418) })(c)
	})
	server := httptest.NewServer(e)
	t.Cleanup(server.Close)
	client, resp, err := websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http")+path, http.Header{"Authorization": {"Bearer caller"}, "Cookie": {"local=yes"}, "Openai-Organization": {"local"}, "Openai-Safety-Identifier": {"example123"}})
	closeRealtimeResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeRealtimeSocket(client) })
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	return client
}

func TestProjectRealtimeWebsocket(t *testing.T) {
	for _, item := range []struct {
		name, path, query, wire, frame, event, model string
		codex                                        bool
	}{
		{"direct", "", "model=gpt-realtime-2.1", "model=gpt-realtime-2.1", `{"type":"response.create"}`, realtimeDone, "gpt-realtime-2.1", false},
		{"codex", "", "model=gpt-realtime-2.1", "model=gpt-realtime-2.1", `{"type":"input_audio_buffer.append","audio":"AQID"}`, realtimeDone, "gpt-realtime-2.1", true},
		{"transcription", "", "intent=transcription", "intent=transcription", speechUpdate("gpt-realtime-whisper"), `{"type":"conversation.item.input_audio_transcription.completed","item_id":"one","usage":{"seconds":4}}`, "gpt-realtime-whisper", true},
		{"translation", "/translations", "model=gpt-realtime-translate", "model=gpt-realtime-translate", `{"type":"session.update","session":{"audio":{"output":{"language":"es"}}}}`, `{"type":"session.closed","usage":{"seconds":4}}`, "gpt-realtime-translate", false},
	} {
		t.Run(item.name, func(t *testing.T) {
			h, _, _ := mediaFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.RequestURI() != "/gateway/v1/realtime"+item.path+"?"+item.wire || r.Header.Get("Authorization") != "Bearer synthetic-project" || r.Header.Get("Cookie") != "" || r.Header.Get("OpenAI-Organization") != "" || r.Header.Get("OpenAI-Safety-Identifier") != "example123" {
					t.Error("wrong project routing or headers")
				}
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer closeRealtimeSocket(conn)
				_, frame, err := conn.ReadMessage()
				if err != nil || string(frame) != item.frame {
					t.Error("incorrect Realtime event")
					return
				}
				_ = conn.WriteMessage(websocket.TextMessage, []byte(item.event))
			}, item.codex, config.LiveMediaDirect, item.model, registry.LiveTranscribeModelID)
			sink := observeUsage(t, h)
			handler := h.HandleProjectRealtimeWebsocket
			if item.path != "" {
				handler = h.HandleProjectTranslationWebsocket
			}
			client := projectTestSocket(t, "/v1/realtime"+item.path+"?cpa_channel=project&"+item.query, handler)
			projectWrite(t, client, item.frame)
			if projectRead(t, client) != item.event {
				t.Error("lost native response")
			}
			record := sink.next()
			if record.Model != item.model || record.Media == nil || !record.Media.Project || strings.Contains(record.UpstreamTarget, "?") || record.Media.Seconds != 4 && record.Detail.TotalTokens != 75 {
				t.Fatalf("wrong usage %s %+v", record.Model, record.Media)
			}
		})
	}
}

func TestProjectChannelRequiresExplicitSelection(t *testing.T) {
	for _, test := range []struct {
		q, header string
		want      int
	}{
		{"", "", 418}, {"?model=voice", "", 418}, {"?cpa_channel=project", "", 201}, {"", "project", 201}, {"?cpa_channel=project", "project", 400}, {"?cpa_channel=no", "", 400}, {"?cpa_channel=project&cpa_channel=project", "", 400},
	} {
		c, w := publicLiveRequest(t.Context(), nil)
		c.Request = httptest.NewRequest("POST", "/v1/realtime/calls"+test.q, nil)
		if test.header != "" {
			c.Request.Header.Set("X-CPA-Media-Channel", test.header)
		}
		MediaRoute(func(c *gin.Context) {
			if c.Request.URL.Query().Has("cpa_channel") {
				t.Fatal("selector leaked")
			}
			c.AbortWithStatus(201)
		}, func(c *gin.Context) { c.AbortWithStatus(418) })(c)
		if w.Code != test.want {
			t.Fatalf("got %d want %d", w.Code, test.want)
		}
	}
}

func projectTestOffer(t *testing.T, sdp, session string) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("session", session)
	_ = writer.WriteField("sdp", sdp)
	_ = writer.Close()
	c, w := publicLiveRequest(t.Context(), buf.Bytes())
	c.Request.Header.Set("Content-Type", writer.FormDataContentType())
	return c, w
}

func TestProjectRealtimeWebRTCAndControl(t *testing.T) {
	for _, mode := range []string{"direct", "relay", "auto"} {
		t.Run(mode, func(t *testing.T) {
			remote := localMediaPeer(t, localMediaAPI(t))
			localMediaTrack(t, remote)
			var calls, dials, hangups atomic.Int32
			h, _, id := mediaFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer synthetic-project" {
					t.Error("wrong project credential")
				}
				switch r.URL.RequestURI() {
				case "/gateway/v1/realtime/calls":
					calls.Add(1)
					if r.ParseMultipartForm(1<<20) != nil || !strings.Contains(r.FormValue("session"), "gpt-realtime-2.1") {
						t.Error("invalid session")
						return
					}
					answer := publicLiveAnswer(t, r.Context(), remote, r.FormValue("sdp"))
					w.Header().Set("Location", "https://example.invalid/v1/realtime/calls/rtc_one?private=hidden")
					w.Header().Set("Content-Type", "application/sdp")
					w.WriteHeader(201)
					_, _ = io.WriteString(w, answer)
				case "/gateway/v1/realtime?call_id=rtc_one":
					dials.Add(1)
					ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer closeRealtimeSocket(ws)
					if _, _, err = ws.ReadMessage(); err != nil {
						return
					}
					_ = ws.WriteMessage(websocket.TextMessage, []byte(realtimeDone))
					_, _, _ = ws.ReadMessage()
				case "/gateway/v1/realtime/calls/rtc_one/hangup":
					hangups.Add(1)
					w.WriteHeader(200)
				default:
					t.Errorf("unexpected route %s", r.URL)
					w.WriteHeader(404)
				}
			}, mode == "auto", mode, "gpt-realtime-2.1")
			sink := observeUsage(t, h)
			a, _ := h.manager.GetByID(id)
			h.realtimeControl.remember(a, true)
			c, w := projectTestOffer(t, mediaClientOffer(t), `{"type":"realtime","model":"gpt-realtime-2.1"}`)
			if mode == "auto" {
				c.Set("accessMetadata", map[string]string{sdkaccess.MetadataAllowedProviders: "codex"})
			}
			h.HandleProjectRealtimeCall(c)
			if w.Code != 201 || w.Header().Get("Location") != "/v1/realtime/calls/rtc_one" || !strings.HasPrefix(w.Body.String(), "v=0") {
				t.Fatalf("SDP: %d %.180s", w.Code, w.Body.String())
			}
			for _, caller := range []string{"stranger", "live-caller"} {
				if caller == "live-caller" {
					client := projectTestSocket(t, "/v1/realtime?call_id=rtc_one&cpa_channel=project", h.HandleProjectRealtimeWebsocket)
					projectWrite(t, client, `{"type":"response.create"}`)
					if projectRead(t, client) != realtimeDone {
						t.Fatal("control did not deliver")
					}
					record := sink.next()
					if !record.Media.Project || record.Detail.TotalTokens != 75 || record.Media.WebRTCMode != mode {
						t.Fatal("wrong session meter")
					}
				}
				c, w := publicLiveRequest(t.Context(), nil)
				c.Set("apiKey", caller)
				c.Params = gin.Params{{Key: "call_id", Value: "rtc_one"}}
				if caller == "live-caller" {
					h.UpdateConfig(&config.Config{})
				}
				if mode == "auto" {
					c.Set("accessMetadata", map[string]string{sdkaccess.MetadataAllowedProviders: "codex"})
				}
				h.HandleProjectRealtimeHangup(c)
				c.Writer.WriteHeaderNow()
				if caller == "stranger" && w.Code != 404 || caller == "live-caller" && w.Code != 204 {
					t.Fatal(w.Code, w.Body.String())
				}
			}
			if calls.Load() != 1 || hangups.Load() != 1 || dials.Load() != 1 {
				t.Fatal("duplicated provider exchange")
			}
		})
	}
}

func writeProviderGrant(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"value":"ek_synthetic","expires_at":%d,"session":{"id":"temporary"},"extra":"discard"}`, time.Now().Unix()+25)
}

func TestProjectSpeechSDPAndTemporaryCredentials(t *testing.T) {
	for _, translation := range []bool{false, true} {
		model := registry.LiveTranscribeModelID
		path := "/gateway/v1/realtime"
		session := `{"type":"transcription","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"}}}}`
		if translation {
			model = registry.RealtimeTranslateModelID
			path += "/translations"
			session = `{"model":"gpt-realtime-translate","audio":{"output":{"language":"fr"}}}`
		}
		t.Run(model, func(t *testing.T) {
			remote := localMediaPeer(t, localMediaAPI(t))
			localMediaTrack(t, remote)
			var grants, calls atomic.Int32
			h, cfg, _ := mediaFixture(t, func(w http.ResponseWriter, r *http.Request) {
				data, _ := io.ReadAll(r.Body)
				switch r.URL.Path {
				case path + "/client_secrets":
					grants.Add(1)
					if r.Header.Get("Authorization") != "Bearer synthetic-project" || !json.Valid(data) || !bytes.Contains(data, []byte(model)) {
						t.Error("invalid grant request")
					}
					writeProviderGrant(w)
				case path + "/calls":
					calls.Add(1)
					if r.Header.Get("Authorization") != "Bearer ek_synthetic" || r.Header.Get("Content-Type") != "application/sdp" {
						t.Error("invalid SDP authorization")
					}
					answer := publicLiveAnswer(t, r.Context(), remote, string(data))
					w.Header().Set("Content-Type", "application/sdp")
					_, _ = io.WriteString(w, answer)
				default:
					t.Errorf("unexpected %s", r.URL)
					w.WriteHeader(400)
				}
			}, false, "direct", model)
			sink := observeUsage(t, h)
			issue := h.CreateProjectRealtimeSecret
			call := h.HandleProjectRealtimeCall
			if translation {
				issue = h.CreateProjectTranslationSecret
				call = h.HandleProjectTranslationCall
			}
			body := []byte(`{"session":` + session + `}`)
			c, w := publicLiveRequest(t.Context(), body)
			issue(c)
			if w.Code != 404 || grants.Load() != 0 {
				t.Fatal("project token issuance was enabled implicitly")
			}
			c, w = projectTestOffer(t, mediaClientOffer(t), session)
			call(c)
			if w.Code != 200 || !strings.HasPrefix(w.Body.String(), "v=0") || strings.Contains(w.Body.String(), "ek_") {
				t.Fatalf("%d %.160s", w.Code, w.Body.String())
			}
			if r := sink.next(); r.Media == nil || r.Media.Status != "unknown" || r.Media.Kind != "speech" || !r.Media.Project {
				t.Fatal("SDP time counted as speech")
			}
			cfg.Multimedia.RealtimeClientSecrets = true
			h.UpdateConfig(cfg)
			c, w = publicLiveRequest(t.Context(), body)
			issue(c)
			if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || !strings.Contains(w.Body.String(), "ek_synthetic") || strings.Contains(w.Body.String(), "discard") {
				t.Fatal("provider grant unavailable")
			}
			for _, input := range []string{`{"session":` + session + `,"expires_after":{"seconds":1}}`, `{"session":` + session + `,"session":{}}`, `{"session":{"model":"gpt-live-1.2"}}`} {
				c, w = publicLiveRequest(t.Context(), []byte(input))
				issue(c)
				if w.Code != 400 {
					t.Fatal("accepted invalid grant")
				}
			}
			if calls.Load() != 1 || grants.Load() != 2 {
				t.Fatal("unexpected upstream calls")
			}
		})
	}
}
