package live

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pion/webrtc/v4"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const liveRoutePath = "/v1/live/sessions"

func publicLiveFixture(t *testing.T, relay bool, upstream http.HandlerFunc, customize ...func(*config.Config)) (*Handler, *config.Config, string) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(upstream)
	t.Cleanup(server.Close)
	cfg := &config.Config{}
	cfg.ProxyURL = "direct"
	cfg.Multimedia.LiveSessions = true
	cfg.Codex.LiveMediaRelay = config.CodexLiveMediaRelayConfig{Enabled: relay, MaxSessions: 1, MaxVideoKbps: 1800}
	cfg.APIKeys = []string{"live-caller"}
	cfg.OpenAICompatibility = []config.OpenAICompatibility{{
		Name: "live-fixture", BaseURL: server.URL + "/gateway/v1/",
		APIKeyEntries: []config.OpenAICompatibilityAPIKey{{APIKey: "synthetic-project"}},
		Models:        []config.OpenAICompatibilityModel{{Name: auth.OpenAILiveModel}, {Name: "gpt-6-luna"}},
		Headers:       map[string]string{"X-Project": "from-config"},
	}}
	for _, change := range customize {
		change(cfg)
	}
	cfg.IndexAPICredentials()
	entries, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{
		Config: cfg, Now: time.Now(), IDGenerator: synthesizer.NewStableIDGenerator(),
	})
	if err != nil || len(entries) == 0 {
		t.Fatal("failed to synthesize Live compatibility settings")
	}
	manager := auth.NewManager(nil, nil, nil)
	manager.SetConfig(cfg)
	reg := registry.GetGlobalRegistry()
	for _, a := range entries {
		if a.Provider == "codex" {
			manager.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
		} else {
			manager.RegisterExecutor(executor.NewOpenAICompatExecutor(a.ExecutionProvider(), cfg))
		}
		if _, err := manager.Register(t.Context(), a); err != nil {
			t.Fatal("failed to register Live fixture")
		}
		kind := "openai-compatibility"
		if a.Provider == "codex" {
			kind = "openai"
		}
		reg.RegisterClient(a.ID, a.ExecutionProvider(), []*registry.ModelInfo{{ID: auth.OpenAILiveModel, Type: kind}, {ID: "gpt-6-luna", Type: kind}})
		t.Cleanup(func() { reg.UnregisterClient(a.ID) })
	}
	h := NewHandler(cfg, manager)
	t.Cleanup(h.Close)
	if relay {
		useLocalHandlerMedia(t, h)
	}
	return h, cfg, entries[0].ID
}

func publicLiveRequest(ctx context.Context, body []byte) (*gin.Context, *httptest.ResponseRecorder) {
	c, recorder := liveHandlerRequest(ctx, "live-caller", "live-fixture")
	c.Set("accessProvider", sdkaccess.DefaultAccessProviderName)
	c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, liveRoutePath, bytes.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json; charset=utf-8")
	return c, recorder
}

func publicLiveBody(t *testing.T, offer string) []byte {
	t.Helper()
	body, err := marshalLiveSession(map[string]string{"model": auth.OpenAILiveModel}, offer)
	if err != nil {
		t.Fatal("could not encode synthetic offer")
	}
	return body
}

func publicLiveAnswer(t *testing.T, ctx context.Context, upstream *webrtc.PeerConnection, offer string) string {
	t.Helper()
	if err := upstream.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer}); err != nil {
		t.Error("mock upstream rejected offer")
		return ""
	}
	gathered := webrtc.GatheringCompletePromise(upstream)
	answer, err := upstream.CreateAnswer(nil)
	if err != nil || upstream.SetLocalDescription(answer) != nil {
		t.Error("mock upstream could not prepare answer")
		return ""
	}
	select {
	case <-gathered:
		return upstream.LocalDescription().SDP
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Error("mock upstream gathering did not finish")
	}
	return ""
}

func assertPublicLiveReleased(t *testing.T, h *Handler) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		h.liveSessions.mu.Lock()
		n := len(h.liveSessions.entries) + h.liveSessions.reserved
		h.liveSessions.mu.Unlock()
		h.mediaLimiter.mu.Lock()
		active := h.mediaLimiter.active
		h.mediaLimiter.mu.Unlock()
		logical := h.manager.TrafficController().Overview(time.Now(), 60, false, false).Active
		if n == 0 && active == 0 && logical == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Live resources remain: registry slots=%d media=%d requests=%d", n, active, logical)
		}
		time.Sleep(time.Millisecond)
	}
}

func enableCodexProjectFixture(cfg *config.Config) {
	source := cfg.OpenAICompatibility[0]
	cfg.CodexKey = []config.CodexKey{{
		BaseURL: source.BaseURL, APIKey: source.APIKeyEntries[0].APIKey, Headers: source.Headers,
		Models: []config.CodexModel{{Name: auth.OpenAILiveModel}, {Name: "gpt-6-luna"}},
	}}
	cfg.OpenAICompatibility = nil
}

func TestPublicLiveHTTPWebRTCLoopback(t *testing.T) {
	for _, tc := range []struct {
		provider string
		mode     string
	}{
		{"live-fixture", "direct"}, {"live-fixture", "relay"}, {"live-fixture", "auto"},
		{"codex", "direct"}, {"codex", "relay"}, {"codex", "auto"},
	} {
		relay := tc.mode != config.LiveMediaDirect
		t.Run(tc.provider+"/"+tc.mode, func(t *testing.T) {
			client := localMediaPeer(t, localVideoAPI(t, "1"))
			audio := localMediaTrack(t, client)
			video, _ := localVideoTrack(t, client, "1")
			toClient := observeMediaAudio(client)
			channel, err := client.CreateDataChannel(realtimeDataChannelLabel, nil)
			if err != nil {
				t.Fatal("failed to create event channel")
			}
			opened := make(chan struct{})
			closed := make(chan string, 1)
			channel.OnOpen(func() { close(opened) })
			channel.OnMessage(func(m webrtc.DataChannelMessage) { closed <- string(m.Data) })
			offer := localMediaDescription(t, client, true)
			upstream := localMediaPeer(t, localVideoAPI(t, "1"))
			remoteAudio := localMediaTrack(t, upstream)
			toServer, frames := observeMediaAV(t, upstream)
			ready := make(chan *webrtc.DataChannel, 1)
			events := make(chan string, 1)
			upstream.OnDataChannel(func(dc *webrtc.DataChannel) {
				dc.OnOpen(func() { ready <- dc })
				dc.OnMessage(func(m webrtc.DataChannelMessage) { events <- string(m.Data) })
			})
			const opaque = "live_opaque:1.2/fixture"
			var received atomic.Int32
			answers := make(chan string, 1)
			h, _, authID := publicLiveFixture(t, relay, func(w http.ResponseWriter, r *http.Request) {
				if received.Add(1) != 1 || r.Method != http.MethodPost || r.URL.Path != "/gateway/v1/live/sessions" || r.URL.RawQuery != "" ||
					r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer synthetic-project" ||
					r.Header.Get("X-Project") != "from-config" || r.Header.Get("Cookie") != "" || r.Header.Get("Chatgpt-Account-Id") != "" {
					t.Error("unexpected route, headers or additional session request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				body, err := readLiveEnvelope(r.Body)
				p, errPayload := parseLiveSession(body)
				if err != nil || errPayload != nil || (offer == p.offer) == relay || p.delegation != "gpt-6-luna" ||
					liveString(p.session["instructions"]) != "Synthetic test" || !bytes.Contains(body, []byte("90071992547409931234")) {
					t.Error("unexpected offer or session settings")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				answer := publicLiveAnswer(t, r.Context(), upstream, p.offer)
				answers <- answer
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Location", "/v1/realtime/calls/wrong")
				w.Header().Set("Set-Cookie", "private=1")
				w.WriteHeader(http.StatusCreated)
				reply, _ := marshalLiveSession(map[string]string{"id": opaque, "client_secret": "redact-me"}, answer)
				_, _ = w.Write(reply)
			}, func(cfg *config.Config) {
				cfg.Codex.LiveMediaRelay.Mode = tc.mode
				if tc.provider == "codex" {
					enableCodexProjectFixture(cfg)
				}
			})
			sink := observeUsage(t, h)
			// Exercise the actual POST route on both HTTP legs. Only the
			// authenticated principal and access policy are fixture values.
			router := gin.New()
			router.POST(liveRoutePath, func(c *gin.Context) {
				if c.GetHeader("Authorization") != "Bearer live-caller" {
					c.AbortWithStatus(http.StatusUnauthorized)
					return
				}
				c.Set("apiKey", "live-caller")
				c.Set("accessProvider", sdkaccess.DefaultAccessProviderName)
				c.Set("accessMetadata", map[string]string{sdkaccess.MetadataAllowedProviders: tc.provider})
			}, h.HandleLiveSession)
			gateway := httptest.NewServer(router)
			defer gateway.Close()
			session := json.RawMessage(`{"model":"gpt-live-1.2","instructions":"Synthetic test","metadata":{"sequence":90071992547409931234},"audio":{"output":{"voice":"marin"}},"delegation":{"type":"responses","responses":{"model":"gpt-6-luna","instructions":"Test","tools":[{"type":"web_search"}],"tool_choice":"auto"}}}`)
			body, _ := marshalLiveSession(session, offer)
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, gateway.URL+liveRoutePath+"?base_url=ignored", bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer live-caller")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Cookie", "private=1")
			req.Header.Set("Chatgpt-Account-Id", "private")
			resp, err := gateway.Client().Do(req)
			if err != nil {
				t.Fatal("local gateway request failed")
			}
			result, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusCreated || resp.Header.Get("Location") != "" || resp.Header.Get("Set-Cookie") != "" ||
				resp.Header.Get("Cache-Control") != "no-store" || bytes.Contains(result, []byte("redact-me")) {
				t.Fatalf("unexpected gateway response, status=%d", resp.StatusCode)
			}
			id, answer, ok := liveSessionAnswer(result)
			if !ok || id != opaque || (answer == receiveMediaValue(t, answers)) == relay || relay && !strings.Contains(answer, "b=TIAS:1800000") {
				t.Fatal("invalid session ID, SDP exchange or bandwidth")
			}
			if err := client.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
				t.Fatal("client could not install Live answer")
			}
			receiveMediaValue(t, opened)
			remote := receiveMediaValue(t, ready)
			if relay {
				c, _ := publicLiveRequest(t.Context(), body)
				owner, _ := requestCallOwner(c)
				key := liveSessionKey(id)
				call := h.liveSessions.find(key, owner)
				if call == nil || call.lease.Context().Value("gin") != nil || h.liveSessions.find(key, callOwner{1}) != nil || h.calls.find(key, owner) != nil {
					t.Fatal("relay ownership or context isolation failed")
				}
			} else {
				assertPublicLiveReleased(t, h)
			}
			h.UpdateConfig(&config.Config{})
			sendMediaAudio(t, audio, toServer, []byte{0xf8, 0xff, 0xfe})
			sendMediaAudio(t, remoteAudio, toClient, []byte{0xf8, 0xfe, 0xfd})
			if relay {
				checkVideoFrame(t, video, frames, "1")
				for _, event := range []string{`{"type":"session.usage.updated","usage":{"seconds":3}}`, delegatedDone, delegatedDone} {
					if remote.SendText(event) != nil || receiveMediaValue(t, closed) != event {
						t.Fatal("project usage frame changed")
					}
				}
				if r := sink.next(); !r.Auxiliary || r.Model != "gpt-6-luna" || r.Detail.TotalTokens != 42 || r.AuthID != authID {
					t.Fatal("missing delegated usage before close")
				}
				sink.empty()
			}
			if channel.SendText(`{"type":"session.close"}`) != nil || receiveMediaValue(t, events) != `{"type":"session.close"}` ||
				remote.SendText(rtcClosed) != nil || receiveMediaValue(t, closed) != rtcClosed {
				t.Fatal("Live finalization events did not reach both peers")
			}
			r := sink.next()
			if r.Auxiliary || r.Model != auth.OpenAILiveModel || r.AuthID != authID || r.APIKey != "live-caller" ||
				r.AuthIndex == "" || r.Provider != tc.provider || r.Source == "synthetic-project" ||
				r.Media == nil || !r.Media.Project || r.Media.Kind != "live" || r.Media.VideoSeconds != 0 {
				t.Fatal("incorrect project attribution or inferred video duration")
			}
			if r.Media.WebRTCMode != tc.mode || (r.Media.WebRTCTransport == "relay") != relay || (r.Media.WebRTCFallback == "single_offer") != (tc.mode == "auto") {
				t.Fatal("incorrect project media route evidence")
			}
			if relay && (r.Media.Status != "partial" || r.Media.Seconds != 8.8 || r.Media.ActiveSeconds != 8.8) ||
				!relay && (r.Media.Status != "unknown" || r.Media.Seconds != 0) {
				t.Fatal("project evidence completeness was lost")
			}
			_ = channel.Close()
			assertPublicLiveReleased(t, h)
			if received.Load() != 1 {
				t.Fatal("cleanup sent an extra HTTP request")
			}
		})
	}
}

func TestPublicLiveCodexChannelEligibilityAndNoReplay(t *testing.T) {
	body := publicLiveBody(t, localVideoOffer(t))
	for _, tc := range []struct {
		name   string
		status int
		calls  int32
	}{
		{"off", 404, 0}, {"responses-only", 503, 0}, {"other", 503, 0}, {"alias", 503, 0},
		{"private", 503, 0}, {"excluded", 503, 0}, {"forbidden", 403, 0}, {"upstream-403", 403, 1},
		{"upstream-404", 404, 1}, {"upstream-429", 429, 1}, {"upstream-500", 500, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			h, _, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("Authorization") != "Bearer synthetic-project" || r.URL.Path != "/gateway/v1/live/sessions" {
					t.Error("wrong channel")
				}
				http.Error(w, "sensitive detail", tc.status)
			}, func(cfg *config.Config) {
				cfg.Codex.LiveEnabled = true
				other := cfg.OpenAICompatibility[0]
				enableCodexProjectFixture(cfg)
				key := &cfg.CodexKey[0]
				key.Priority = 50
				key.Websockets = true
				switch tc.name {
				case "off":
					cfg.Multimedia.LiveSessions = false
				case "responses-only":
					key.Models = nil
				case "other":
					key.Models = []config.CodexModel{{Name: "gpt-realtime"}}
				case "alias":
					key.Models = []config.CodexModel{{Name: "other", Alias: auth.OpenAILiveModel}}
				case "private":
					key.Models[0].Alias = "renamed"
				case "excluded":
					key.ExcludedModels = []string{"gpt-live-*"}
				}
				if tc.calls > 0 {
					other.APIKeyEntries[0].APIKey = "must-not-retry"
					cfg.OpenAICompatibility = []config.OpenAICompatibility{other}
					cfg.RequestRetry = 3
				}
			})
			c, w := publicLiveRequest(t.Context(), body)
			if tc.name != "forbidden" {
				c.Set("accessMetadata", map[string]string{sdkaccess.MetadataAllowedProviders: "codex,live-fixture"})
			}
			h.HandleLiveSession(c)
			if calls.Load() != tc.calls || w.Code != tc.status || bytes.Contains(w.Body.Bytes(), []byte("sensitive detail")) {
				t.Fatalf("got %d calls, status %d", calls.Load(), w.Code)
			}
			assertPublicLiveReleased(t, h)
		})
	}
}
