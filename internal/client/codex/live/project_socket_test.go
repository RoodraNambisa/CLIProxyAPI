package live

import (
	"bytes"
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
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

const (
	projectHello  = `{"type":"session.start","event_id":"evt1","session":{"model":"gpt-live-1.2","audio":{"format":{"type":"audio/pcm","rate":24000},"output":{"voice":"marin"}},"delegation":{"type":"responses","responses":{"model":"gpt-6-luna","tools":[{"type":"web_search"}],"tool_choice":"auto"}}}}`
	projectAck    = `{"type":"session.started","session":{"id":"test-live","model":"gpt-live-1.2"}}`
	projectAudio  = `{"type":"session.input_audio.append","audio":"AAAABA=="}`
	projectUpdate = `{"type":"session.update","session":{"delegation":{"type":"responses","responses":{"instructions":"Use short answers."}}}}`
)

func openProjectSocket(t *testing.T, h *Handler, provider string) *websocket.Conn {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET(liveRoutePath, func(c *gin.Context) {
		c.Set("apiKey", "live-caller")
		c.Set("accessProvider", sdkaccess.DefaultAccessProviderName)
		if provider != "" {
			c.Set("accessMetadata", map[string]string{sdkaccess.MetadataAllowedProviders: provider})
		}
		h.HandleProjectLiveWebsocket(c)
	})
	srv := httptest.NewServer(engine)
	t.Cleanup(srv.Close)
	client, resp, err := websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http")+liveRoutePath, http.Header{
		"Authorization": {"Bearer caller"}, "Cookie": {"local=caller"}, "Openai-Project": {"not-configured"}, "X-Project": {"caller-supplied"},
	})
	closeRealtimeResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeRealtimeSocket(client) })
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	return client
}

func projectWrite(t *testing.T, c *websocket.Conn, s string) {
	t.Helper()
	if err := c.WriteMessage(websocket.TextMessage, []byte(s)); err != nil {
		t.Fatal(err)
	}
}
func projectRead(t *testing.T, c *websocket.Conn) string {
	t.Helper()
	kind, b, err := c.ReadMessage()
	if err != nil || kind != websocket.TextMessage {
		t.Fatalf("text event: kind=%d err=%v", kind, err)
	}
	return string(b)
}

func TestProjectLivePrimaryWebsocket(t *testing.T) {
	for _, provider := range []string{"live-fixture", "codex", "alias"} {
		t.Run(provider, func(t *testing.T) {
			var hits atomic.Int32
			const delta = `{"type":"session.output_audio.delta","delta":"AQID"}`
			const snapshot = `{"type":"session.usage.updated","usage":{"seconds":2.75}}`
			const final = `{"type":"session.closed","usage":{"seconds":6,"standby_seconds":1}}`
			const closeEvent = `{"type":"session.close"}`
			expect := projectHello
			if provider == "alias" {
				expect = strings.Replace(expect, auth.OpenAILiveModel, "wire-live", 1)
			}
			server := func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.Method != "GET" || r.URL.RequestURI() != "/gateway/v1/live/sessions" || r.Header.Get("Authorization") != "Bearer synthetic-project" || r.Header.Get("Cookie") != "" || r.Header.Get("OpenAI-Project") != "" || r.Header.Get("X-Project") != "from-config" {
					t.Error("unexpected project endpoint or credential headers")
					http.Error(w, "denied", 403)
					return
				}
				var upgrader websocket.Upgrader
				c, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer closeRealtimeSocket(c)
				_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
				for _, step := range []struct {
					input  string
					output []string
				}{
					{expect, []string{projectAck}}, {projectAudio, []string{delta, snapshot}}, {projectUpdate, []string{delegatedDone, delegatedDone}}, {closeEvent, []string{final}},
				} {
					kind, b, err := c.ReadMessage()
					if err != nil || kind != websocket.TextMessage || string(b) != step.input {
						t.Errorf("incorrect input event %q: %v", b, err)
						return
					}
					for _, event := range step.output {
						if err := c.WriteMessage(websocket.TextMessage, []byte(event)); err != nil {
							t.Error(err)
							return
						}
					}
				}
				// The gateway releases its slot on session.closed even if
				// the provider leaves the physical socket open.
				if _, _, err := c.ReadMessage(); err == nil {
					t.Error("unexpected extra frame")
				}
			}
			h, _, id := publicLiveFixture(t, false, server, func(cfg *config.Config) {
				cfg.Codex.LiveMediaRelay.Mode = config.LiveMediaRelay
				switch provider {
				case "codex":
					enableCodexProjectFixture(cfg)
				case "alias":
					cfg.OpenAICompatibility[0].Models[0] = config.OpenAICompatibilityModel{Name: "wire-live", Alias: auth.OpenAILiveModel}
				}
			})
			sink := observeUsage(t, h)
			c := openProjectSocket(t, h, "")
			if hits.Load() != 0 {
				t.Fatal("connected upstream before session.start")
			}
			projectWrite(t, c, projectHello)
			if got := projectRead(t, c); got != projectAck {
				t.Fatalf("start: %s", got)
			}
			h.UpdateConfig(&config.Config{}) // Established sockets keep their lease.
			projectWrite(t, c, projectAudio)
			for _, want := range []string{delta, snapshot} {
				if got := projectRead(t, c); got != want {
					t.Fatal(got)
				}
			}
			projectWrite(t, c, projectUpdate)
			for range 2 {
				if got := projectRead(t, c); got != delegatedDone {
					t.Fatal(got)
				}
			}
			projectWrite(t, c, closeEvent)
			if got := projectRead(t, c); got != final {
				t.Fatal(got)
			}
			if _, _, err := c.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseNormalClosure) {
				t.Errorf("close: %v", err)
			}
			aux, r := sink.next(), sink.next()
			if !aux.Auxiliary || aux.Detail.TotalTokens != 42 || aux.Model != "gpt-6-luna" {
				t.Fatalf("delegation: %+v", aux.Detail)
			}
			if r.Media == nil || !r.Media.Project || r.Media.Kind != "live" || r.Media.Status != "reported" || r.Media.Seconds != 6 || r.Media.StandbySeconds != 1 || r.Media.ActiveSeconds != 5 || r.Media.WebRTCMode != "" || r.Model != auth.OpenAILiveModel || r.ResponseModel != auth.OpenAILiveModel || r.UpstreamTransport != usage.TransportWebSocket || r.AuthID != id || r.Failed || r.Auxiliary {
				t.Fatalf("unexpected usage: %+v", r.Media)
			}
			if hits.Load() != 1 {
				t.Fatal("unexpected retry")
			}
			assertPublicLiveReleased(t, h)
			sink.empty()
		})
	}
}

func TestProjectLiveRejections(t *testing.T) {
	for _, tc := range []struct {
		name, body, provider, code string
		hits                       int32
	}{
		{"not-start", projectAudio, "", "invalid_live_request", 0},
		{"invalid-json", projectHello + "{}", "", "invalid_live_request", 0},
		{"unsupported-model", strings.Replace(projectHello, auth.OpenAILiveModel, "gpt-live-1.2-codex", 1), "", "invalid_live_request", 0},
		{"duplicate", strings.Replace(projectHello, `"model":`, `"\u006dodel":"other","model":`, 1), "", "invalid_live_request", 0},
		{"invalid-size", strings.Repeat(" ", MaxLiveEnvelope) + projectHello, "", "invalid_live_request", 0},
		{"bad-tool", strings.Replace(projectHello, "web_search", "mcp", 1), "", "invalid_live_request", 0},
		{"not-configured", strings.Replace(projectHello, "gpt-6-luna", "unregistered", 1), "", "live_auth_unavailable", 0},
		{"provider", projectHello, "unrelated", "provider_not_allowed", 0},
		{"denied", projectHello, "", "live_upstream_error", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			h, _, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				http.Error(w, "do not expose", 403)
			})
			c := openProjectSocket(t, h, tc.provider)
			projectWrite(t, c, tc.body)
			response := projectRead(t, c)
			if gjson.Get(response, "error.code").String() != tc.code || strings.Contains(response, "do not expose") || hits.Load() != tc.hits {
				t.Fatalf("response=%s attempts=%d", response, hits.Load())
			}
			if tc.hits != 0 && (gjson.Get(response, "error.status").Int() != 403 || gjson.Get(response, "error.client_event_id").Str != "evt1") {
				t.Fatalf("missing upstream status: %s", response)
			}
			assertPublicLiveReleased(t, h)
		})
	}
}

func TestProjectStartAudioAndClientHistory(t *testing.T) {
	for _, format := range []string{
		`{"type":"audio/pcm","rate":16000}`, `{"type":"audio/pcm","rate":24000}`,
		`{"type":"audio/pcmu","rate":8000}`, `{"type":"audio/pcma","rate":8000}`,
	} {
		data := []byte(`{"type":"session.start","session":{"model":"gpt-live-1.2","input":[{"role":"user","content":[{"type":"input_text","text":"example"}]}],"delegation":{"type":"client"},"audio":{"format":` + format + `,"output":{"voice":"marin","gain_db":0}}}}`)
		start, err := parseProjectStart(data)
		if err != nil || start.delegation != "" {
			t.Fatalf("unexpected startup: %v", err)
		}
		out, err := start.forModel(auth.OpenAILiveModel)
		if err != nil || !bytes.Equal(out, data) {
			t.Fatal("changed startup fields")
		}
	}
}

func TestProjectLiveCommands(t *testing.T) {
	for _, event := range []string{
		projectAudio, projectUpdate, `{"type":"response.create"}`,
		`{"type":"session.input_audio.mute"}`, `{"type":"session.close"}`,
	} {
		if !validProjectCommand([]byte(event), "gpt-6-luna") {
			t.Errorf("rejected %s", event)
		}
	}
	for _, event := range []string{
		projectHello, `{"type":"session.input_audio.append","audio":"x","type":"session.start"}`,
		`{"type":"session.update","session":{"model":"other"}}`,
		`{"type":"session.update","session":{"delegation":{"type":"responses","responses":{"model":"other"}}}}`,
		`{"type":"session.update","session":{"delegation":{"type":"responses","responses":{"tools":[{"type":"mcp"}]}}}}`,
		`{"type":"response.create","response":{"model":"unconfigured"}}`, `{"type":"session.warm"}`, `{"type":"session.update","session":{"delegation":{"type":"client"}}}`,
	} {
		if validProjectCommand([]byte(event), "gpt-6-luna") {
			t.Errorf("accepted %s", event)
		}
	}
	if validProjectCommand([]byte(projectUpdate), "") {
		t.Error("unbound project delegated work")
	}
}

func BenchmarkProjectLiveAudio(b *testing.B) {
	data := bytes.Replace([]byte(projectAudio), []byte("AAAABA=="), bytes.Repeat([]byte("AAAA"), 1600), 1)
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		if !validProjectCommand(data, "") {
			b.Fatal("audio rejected")
		}
	}
}

func TestProjectLiveInterruption(t *testing.T) {
	for _, scenario := range []string{"reject", "disconnect", "duplicate", "snapshot", "unknown", "shutdown", "revoke"} {
		t.Run(scenario, func(t *testing.T) {
			const snapshot = `{"type":"session.usage.updated","usage":{"seconds":7}}`
			const denied = `{"type":"error","error":{"code":"model_not_found","client_event_id":"evt1"}}`
			ended := make(chan struct{})
			h, _, id := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
				defer close(ended)
				var u websocket.Upgrader
				c, err := u.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer closeRealtimeSocket(c)
				_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
				if _, _, err = c.ReadMessage(); err != nil {
					t.Error(err)
					return
				}
				if scenario == "disconnect" {
					return
				}
				if scenario == "reject" {
					_ = c.WriteMessage(websocket.TextMessage, []byte(denied))
					return
				}
				_ = c.WriteMessage(websocket.TextMessage, []byte(projectAck))
				if scenario == "snapshot" {
					_ = c.WriteMessage(websocket.TextMessage, []byte(snapshot))
					return
				}
				if scenario == "unknown" {
					return
				}
				if _, _, err = c.ReadMessage(); err == nil {
					t.Error("second start forwarded")
				}
			})
			sink := observeUsage(t, h)
			c := openProjectSocket(t, h, "live-fixture")
			projectWrite(t, c, projectHello)
			switch scenario {
			case "disconnect":
				if got := projectRead(t, c); gjson.Get(got, "error.code").Str != "live_start_failed" {
					t.Fatal("lost provider startup error")
				}
			case "reject":
				if got := projectRead(t, c); got != denied {
					t.Fatal(got)
				}
			default:
				if got := projectRead(t, c); got != projectAck {
					t.Fatal(got)
				}
				switch scenario {
				case "snapshot":
					if got := projectRead(t, c); got != snapshot {
						t.Fatal(got)
					}
				case "duplicate":
					projectWrite(t, c, projectHello)
				case "shutdown":
					h.Close()
				case "revoke":
					if err := h.manager.Delete(t.Context(), id); err != nil {
						t.Fatal(err)
					}
				}
			}
			if _, _, err := c.ReadMessage(); err == nil {
				t.Fatal("missing close")
			}
			select {
			case <-ended:
			case <-time.After(3 * time.Second):
				t.Fatal("provider did not close")
			}
			r := sink.next()
			if r.Media == nil || r.Media.Kind != "live" || !r.Media.Project || r.Failed != (scenario == "reject" || scenario == "disconnect") {
				t.Fatalf("unexpected session: %+v", r.Media)
			}
			if scenario == "snapshot" {
				if r.Media.Status != "partial" || r.Media.Seconds != 7 {
					t.Errorf("bad lower bound %+v", r.Media)
				}
			} else if r.Media.Status != "unknown" {
				t.Fatal("invented duration")
			}
			assertPublicLiveReleased(t, h)
			sink.empty()
		})
	}
}

func TestProjectLivePendingUpgradeCancellation(t *testing.T) {
	for _, disable := range []bool{false, true} {
		started := make(chan struct{})
		ended := make(chan struct{})
		h, _, _ := publicLiveFixture(t, false, func(_ http.ResponseWriter, r *http.Request) {
			close(started)
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				t.Error("stalled upgrade not cancelled")
			}
			close(ended)
		})
		c := openProjectSocket(t, h, "")
		projectWrite(t, c, projectHello)
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("missing upstream connection")
		}
		if disable {
			h.UpdateConfig(&config.Config{})
		} else {
			closeRealtimeSocket(c)
		}
		select {
		case <-ended:
		case <-time.After(4 * time.Second):
			t.Fatal("pending connection not released")
		}
		assertPublicLiveReleased(t, h)
		h.Close()
	}
}

func TestProjectLiveDisableBeforeSessionStarted(t *testing.T) {
	started := make(chan struct{})
	ended := make(chan struct{})
	h, cfg, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		var upgrader websocket.Upgrader
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer closeRealtimeSocket(c)
		defer close(ended)
		_ = c.SetReadDeadline(time.Now().Add(4 * time.Second))
		if _, _, err = c.ReadMessage(); err != nil {
			t.Error(err)
			return
		}
		close(started)
		if _, _, err = c.ReadMessage(); err == nil {
			t.Error("unexpected command before acknowledgment")
		}
	})
	sink := observeUsage(t, h)
	c := openProjectSocket(t, h, "")
	projectWrite(t, c, projectHello)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("start not forwarded")
	}
	h.UpdateConfig(&config.Config{})
	h.UpdateConfig(cfg)
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("disable left unconfirmed session running")
	}
	if _, data, err := c.ReadMessage(); err == nil {
		t.Fatalf("unexpected event after disable: type=%s code=%s", gjson.GetBytes(data, "type").Str, gjson.GetBytes(data, "error.code").Str)
	}
	if r := sink.next(); !r.Failed || r.Media == nil || r.Media.Status != "unknown" {
		t.Fatal("missing session must not be reported as successful")
	}
	assertPublicLiveReleased(t, h)
	sink.empty()
}
