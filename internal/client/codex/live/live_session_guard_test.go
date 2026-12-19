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

	"github.com/pion/webrtc/v4"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestPublicLiveAdmissionAndPayload(t *testing.T) {
	var attempts atomic.Int32
	h, cfg, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})
	offer := localVideoOffer(t)
	body := publicLiveBody(t, offer)
	for _, codex := range []bool{true, false} {
		off := &config.Config{}
		off.Codex.LiveEnabled = codex
		h.UpdateConfig(off)
		c, rec := publicLiveRequest(t.Context(), body)
		h.HandleLiveSession(c)
		if rec.Code != http.StatusNotFound {
			t.Fatal("disabled public route was available")
		}
	}
	h.UpdateConfig(cfg)
	for _, tc := range []struct {
		name   string
		status int
	}{
		{"anonymous", 401}, {"realtime-grant", 401}, {"provider", 403}, {"wrong-target", 503},
		{"content-type", 415}, {"cancelled", 499}, {"size", 413}, {"sdp-size", 413},
		{"bad-json", 400}, {"repeated-model", 400}, {"unsupported-model", 400}, {"transport", 400}, {"wrong-channel", 400},
		{"url", 400}, {"secret", 400}, {"format", 400}, {"remote-tool", 400}, {"delegated-model", 503},
		{"bad-sdp", 400}, {"vp8-only", 400}, {"wrong-direction", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts.Store(0)
			input := string(body)
			replaceModel := func(s string) { input = strings.Replace(input, `"model":`, s+`,"model":`, 1) }
			switch tc.name {
			case "bad-json":
				input += "{}"
			case "repeated-model":
				replaceModel(`"\u006dodel":"other"`)
			case "unsupported-model":
				input = strings.Replace(input, auth.OpenAILiveModel, "gpt-live-1-codex", 1)
			case "transport":
				input = strings.Replace(input, `"type":"webrtc"`, `"type":"websocket"`, 1)
			case "wrong-channel":
				input = strings.Replace(input, "webrtc-datachannel", "invalid-channel", 1)
			case "url":
				input = strings.Replace(input, `"type":"webrtc"`, `"type":"webrtc","url":"https://ignored.invalid"`, 1)
			case "secret":
				replaceModel(`"client_secret":"redact-me"`)
			case "format":
				replaceModel(`"audio":{"format":"pcm"}`)
			case "remote-tool":
				replaceModel(`"delegation":{"type":"responses","responses":{"model":"gpt-6-luna","tools":[{"type":"mcp","server_url":"redact-me"}]}}`)
			case "delegated-model":
				replaceModel(`"delegation":{"type":"responses","responses":{"model":"unconfigured"}}`)
			case "bad-sdp":
				input = string(publicLiveBody(t, "v=0\r\nredact-me"))
			case "vp8-only":
				input = strings.ReplaceAll(input, "H264/90000", "VP8/90000")
			case "wrong-direction":
				input = strings.ReplaceAll(input, "a=sendonly", "a=recvonly")
			case "size":
				input = strings.Repeat(" ", MaxLiveEnvelope+1)
			case "sdp-size":
				input = strings.Replace(input, "v=0", strings.Repeat("s", maxLiveSDP+1), 1)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c, rec := publicLiveRequest(ctx, []byte(input))
			switch tc.name {
			case "anonymous":
				c.Set("apiKey", "")
			case "realtime-grant":
				c.Set(clientSecretContextKey, ClientSecretAuthorization{})
			case "provider":
				c.Set("accessMetadata", map[string]string{sdkaccess.MetadataAllowedProviders: "codex"})
			case "wrong-target":
				c.Set(sdkaccess.CredentialTargetAuthIDContextKey, "other")
			case "content-type":
				c.Request.Header.Set("Content-Type", "application/sdp")
			case "cancelled":
				cancel()
			}
			h.HandleLiveSession(c)
			if rec.Code != tc.status || strings.Contains(rec.Body.String(), "redact-me") || attempts.Load() != 0 {
				t.Fatalf("unsafe request handling, status=%d upstream requests=%d", rec.Code, attempts.Load())
			}
			assertPublicLiveReleased(t, h)
		})
	}
}

func TestPublicLiveRejectsRedirectsAndInvalidUpstream(t *testing.T) {
	offer := localVideoOffer(t)
	for _, tc := range []struct {
		name   string
		status int
	}{
		{"redirect", 502}, {"error", 429}, {"unexpected-success", 502}, {"large", 502},
		{"missing-id", 502}, {"invalid-answer", 502}, {"wrong-transport", 502}, {"rejected-video", 502},
		{"relay-level-change", 502},
		{"vp8", 502}, {"format", 502}, {"mid", 502}, {"inactive", 502}, {"delivery", 201}, {"registry-full", 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relay := tc.name == "delivery" || tc.name == "registry-full" || tc.name == "invalid-answer" || tc.name == "rejected-video" || tc.name == "relay-level-change"
			upstream := localMediaPeer(t, localVideoAPI(t, "1"))
			localMediaTrack(t, upstream)
			upstream.OnDataChannel(func(*webrtc.DataChannel) {})
			var hits atomic.Int32
			h, _, _ := publicLiveFixture(t, relay, func(w http.ResponseWriter, r *http.Request) {
				if hits.Add(1) != 1 {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.Header().Set("Set-Cookie", "redact-me")
				switch tc.name {
				case "redirect":
					http.Redirect(w, r, "/v1/realtime/calls", http.StatusTemporaryRedirect)
					return
				case "error":
					w.WriteHeader(429)
					_, _ = io.WriteString(w, "redact-me"+offer)
					return
				case "unexpected-success":
					w.WriteHeader(http.StatusOK)
					return
				case "large":
					w.WriteHeader(201)
					_, _ = io.WriteString(w, strings.Repeat(" ", MaxLiveEnvelope+1))
					return
				}
				data, _ := readLiveEnvelope(r.Body)
				p, _ := parseLiveSession(data)
				answer := publicLiveAnswer(t, r.Context(), upstream, p.offer)
				id := "live_fixture"
				switch tc.name {
				case "missing-id":
					id = ""
				case "invalid-answer":
					answer = "redact-me"
				case "rejected-video":
					answer = strings.Replace(answer, "m=video 9 ", "m=video 0 ", 1)
				case "relay-level-change":
					answer = strings.Replace(answer, "profile-level-id=42e01f", "profile-level-id=42e01e", 1)
				case "vp8":
					answer = strings.ReplaceAll(answer, "H264/90000", "VP8/90000")
				case "format":
					answer = strings.ReplaceAll(answer, "packetization-mode=1", "packetization-mode=0")
				case "mid":
					answer = strings.Replace(answer, "a=mid:1", "a=mid:unexpected", 1)
				case "inactive":
					answer = strings.Replace(answer, "a=recvonly", "a=inactive", 1)
				}
				payload, _ := marshalLiveSession(map[string]string{"id": id}, answer)
				if tc.name == "wrong-transport" {
					payload = bytes.Replace(payload, []byte(`"webrtc"`), []byte(`"websocket"`), 1)
				}
				w.WriteHeader(201)
				_, _ = w.Write(payload)
			})
			c, rec := publicLiveRequest(t.Context(), publicLiveBody(t, offer))
			if tc.name == "delivery" {
				c.Writer = failedCallWriter{c.Writer}
			}
			wantHits := int32(1)
			if tc.name == "registry-full" {
				h.liveSessions.capacity = 0
				wantHits = 0
			}
			h.HandleLiveSession(c)
			if c.Writer.Status() != tc.status || hits.Load() != wantHits || rec.Header().Get("Location") != "" || rec.Header().Get("Set-Cookie") != "" ||
				strings.Contains(rec.Body.String(), "redact-me") || strings.Contains(rec.Body.String(), "ice-pwd") {
				t.Fatalf("bad upstream handling, status=%d attempts=%d", c.Writer.Status(), hits.Load())
			}
			assertPublicLiveReleased(t, h)
		})
	}
}

func TestPublicLiveCancelsPendingSignaling(t *testing.T) {
	for _, mode := range []string{"cancel", "cancel-body", "disable", "shutdown", "retire"} {
		t.Run(mode, func(t *testing.T) {
			started, stopped := make(chan struct{}), make(chan struct{})
			h, cfg, id := publicLiveFixture(t, true, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if mode == "cancel-body" {
					w.WriteHeader(201)
					_, _ = io.WriteString(w, "{")
					w.(http.Flusher).Flush()
				}
				close(started)
				<-r.Context().Done()
				close(stopped)
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c, rec := publicLiveRequest(ctx, publicLiveBody(t, mediaClientOffer(t)))
			done := make(chan struct{})
			go func() { defer close(done); h.HandleLiveSession(c) }()
			receiveMediaValue(t, started)
			switch mode {
			case "cancel", "cancel-body":
				cancel()
			case "disable":
				h.UpdateConfig(&config.Config{})
				h.UpdateConfig(cfg)
			case "shutdown":
				h.Close()
			case "retire":
				if err := h.manager.Delete(t.Context(), id); err != nil {
					t.Fatal("failed to retire fixture")
				}
			}
			receiveMediaValue(t, stopped)
			receiveMediaValue(t, done)
			if strings.HasPrefix(mode, "cancel") && rec.Code != 499 || mode == "disable" && rec.Code != 404 || rec.Code < 400 {
				t.Fatalf("cancelled request status=%d", rec.Code)
			}
			assertPublicLiveReleased(t, h)
		})
	}
}

func TestPublicLiveConfiguredBaseAndProxy(t *testing.T) {
	for base, want := range map[string]string{
		"https://api.openai.com":              "https://api.openai.com/v1/live/sessions",
		"https://api.openai.com/v1/":          "https://api.openai.com/v1/live/sessions",
		"https://gateway.invalid/api/compat/": "https://gateway.invalid/api/compat/live/sessions",
		"http://api.openai.com/v1":            "", "https://user:pass@gateway.invalid": "", "/v1": "", "https://gateway.invalid/v1?x=y": "", "file:///tmp": "",
	} {
		if got, ok := liveSessionURL(base); got != want || ok != (want != "") {
			t.Fatal("invalid provider URL resolution")
		}
	}
	var bypass, proxied atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Session struct{ Model string } }
		_ = json.NewDecoder(r.Body).Decode(&request)
		if !r.URL.IsAbs() || r.URL.Path != "/gateway/v1/live/sessions" || request.Session.Model != "deployment-live" {
			t.Error("configured proxy or model alias was ignored")
		}
		proxied.Add(1)
		w.WriteHeader(http.StatusUnprocessableEntity)
	}))
	defer proxy.Close()
	h, _, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		bypass.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}, func(cfg *config.Config) {
		cfg.OpenAICompatibility[0].Models[0] = config.OpenAICompatibilityModel{Name: "deployment-live", Alias: auth.OpenAILiveModel}
		cfg.OpenAICompatibility[0].APIKeyEntries[0].ProxyURL = proxy.URL
	})
	c, rec := publicLiveRequest(t.Context(), publicLiveBody(t, mediaClientOffer(t)))
	h.HandleLiveSession(c)
	if rec.Code != http.StatusUnprocessableEntity || proxied.Load() != 1 || bypass.Load() != 0 {
		t.Fatalf("proxy selection failed, status=%d", rec.Code)
	}
	assertPublicLiveReleased(t, h)
}

func TestPublicLiveEstablishedRelayOwnershipAndRelease(t *testing.T) {
	for _, mode := range []string{"retire", "shutdown", "expiry", "duplicate", "registry"} {
		t.Run(mode, func(t *testing.T) {
			client := localMediaPeer(t, localMediaAPI(t))
			localMediaTrack(t, client)
			events, err := client.CreateDataChannel(realtimeDataChannelLabel, nil)
			if err != nil {
				t.Fatal("could not create local data channel")
			}
			opened, remoteOpened := make(chan struct{}), make(chan struct{}, 2)
			events.OnOpen(func() { close(opened) })
			offers := []string{localMediaDescription(t, client, true), mediaClientOffer(t)}
			var upstream []*webrtc.PeerConnection
			for range 2 {
				peer := localMediaPeer(t, localMediaAPI(t))
				localMediaTrack(t, peer)
				peer.OnDataChannel(func(channel *webrtc.DataChannel) {
					channel.OnOpen(func() { remoteOpened <- struct{}{} })
				})
				upstream = append(upstream, peer)
			}
			var hits atomic.Int32
			const id = "live_same_id"
			h, _, authID := publicLiveFixture(t, true, func(w http.ResponseWriter, r *http.Request) {
				i := int(hits.Add(1)) - 1
				if i >= len(upstream) || r.URL.Path != "/gateway/v1/live/sessions" {
					t.Error("unexpected cleanup request")
					w.WriteHeader(400)
					return
				}
				data, _ := readLiveEnvelope(r.Body)
				p, _ := parseLiveSession(data)
				answer := publicLiveAnswer(t, r.Context(), upstream[i], p.offer)
				body, _ := marshalLiveSession(map[string]string{"id": id}, answer)
				w.WriteHeader(201)
				_, _ = w.Write(body)
			}, func(cfg *config.Config) {
				cfg.APIKeys = append(cfg.APIKeys, "second-caller")
				if mode == "duplicate" || mode == "registry" {
					cfg.Codex.LiveMediaRelay.MaxSessions = 2
				}
			})
			if mode == "registry" {
				h.liveSessions.capacity = 1
			}
			c, rec := publicLiveRequest(t.Context(), publicLiveBody(t, offers[0]))
			owner, _ := requestCallOwner(c)
			h.HandleLiveSession(c)
			key := liveSessionKey(id)
			call := h.liveSessions.find(key, owner)
			if rec.Code != http.StatusCreated || call == nil || h.calls.find(id, owner) != nil {
				t.Fatalf("public relay registration failed, status=%d", rec.Code)
			}
			_, answer, ok := liveSessionAnswer(rec.Body.Bytes())
			if !ok || client.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}) != nil {
				t.Fatal("client rejected initial relay answer")
			}
			receiveMediaValue(t, opened)
			receiveMediaValue(t, remoteOpened)
			next, failed := publicLiveRequest(t.Context(), publicLiveBody(t, offers[1]))
			next.Set("apiKey", "second-caller")
			other, _ := requestCallOwner(next)
			h.HandleLiveSession(next)
			if failed.Code != 503 || h.liveSessions.find(key, owner) != call || h.liveSessions.find(key, other) != nil || call.lease.Context().Err() != nil {
				t.Fatalf("rejected setup: status=%d hits=%d original=%v second=%v closed=%v", failed.Code, hits.Load(), h.liveSessions.find(key, owner) == call, h.liveSessions.find(key, other) != nil, call.lease.Context().Err() != nil)
			}
			if mode == "duplicate" {
				if hits.Load() != 2 {
					t.Fatal("duplicate ID was not exercised")
				}
			} else if hits.Load() != 1 || !strings.Contains(failed.Body.String(), "live_media_capacity") {
				t.Fatal("relay capacity was bypassed")
			}
			switch mode {
			case "retire":
				if err := h.manager.Delete(t.Context(), authID); err != nil {
					t.Fatal("credential retirement failed")
				}
			case "expiry":
				h.liveSessions.mu.Lock()
				entry := h.liveSessions.entries[key]
				version := entry.expiry
				h.liveSessions.mu.Unlock()
				h.liveSessions.expire(entry, version)
			default:
				h.Close()
			}
			receiveMediaValue(t, call.lease.Context().Done())
			assertPublicLiveReleased(t, h)
		})
	}
}

func TestPublicLiveCooldownAndRateLimits(t *testing.T) {
	var attempts atomic.Int32
	h, cfg, id := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	}, func(cfg *config.Config) {
		cfg.Routing.Cooldown.StatusCode = 529
		cfg.Routing.PerAuthRequestLimit = 1
		cfg.Routing.PerAuthRequestWindowMinutes = 1
	})
	body := publicLiveBody(t, mediaClientOffer(t))
	check := func(want int, code string, hits int32) {
		t.Helper()
		c, rec := publicLiveRequest(t.Context(), body)
		h.HandleLiveSession(c)
		var response struct{ Error struct{ Code string } }
		if json.Unmarshal(rec.Body.Bytes(), &response) != nil || rec.Code != want || response.Error.Code != code || attempts.Load() != hits {
			t.Errorf("status=%d code=%q hits=%d, want %d %q %d", rec.Code, response.Error.Code, attempts.Load(), want, code, hits)
		}
		if code == "model_cooldown" && rec.Header().Get("Retry-After") == "" {
			t.Error("missing Live cooldown retry hint")
		}
		assertPublicLiveReleased(t, h)
	}
	check(429, "live_upstream_error", 1)
	check(429, "live_rate_limited", 1)

	a, _ := h.manager.GetByID(id)
	a.ModelStates = map[string]*auth.ModelState{auth.OpenAILiveModel: {
		Unavailable: true, NextRetryAfter: time.Now().Add(time.Minute), Quota: auth.QuotaState{Exceeded: true},
	}}
	if _, err := h.manager.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{529, 0, 503} {
		next, err := config.Clone(cfg)
		if err != nil {
			t.Fatal(err)
		}
		next.Routing.PerAuthRequestLimit = 0
		next.Routing.Cooldown.StatusCode = status
		h.manager.SetConfig(next)
		h.UpdateConfig(next)
		if status == 0 {
			status = 429
		}
		check(status, "model_cooldown", 1)
	}
}

func TestPublicLiveManagedModelScopeAndRequestBudget(t *testing.T) {
	var attempts atomic.Int32
	h, _, _ := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if r.Header.Get("Authorization") != "Bearer designated" {
			t.Error("selected a disabled or unauthorized managed key")
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}, func(cfg *config.Config) {
		cfg.Routing.PerAuthRequestLimit = 1
		cfg.Routing.PerAuthRequestWindowMinutes = 1
		high := 50
		// The registry fixture advertises Live for every key. Its stale
		// registration must not override an explicit per-key model list.
		cfg.OpenAICompatibility[0].APIKeyEntries = []config.OpenAICompatibilityAPIKey{
			{APIManagement: config.APIManagement{CredentialID: "excluded"}, APIKey: "other", Priority: &high,
				Models: &[]config.OpenAICompatibilityModel{{Name: "another-model"}}},
			{APIManagement: config.APIManagement{CredentialID: "authorized"}, APIKey: "designated"},
		}
	})
	body := publicLiveBody(t, mediaClientOffer(t))
	for _, want := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		c, rec := publicLiveRequest(t.Context(), body)
		h.HandleLiveSession(c)
		if rec.Code != want || attempts.Load() != 1 {
			t.Fatalf("invalid managed model scope or request budget, status=%d attempts=%d", rec.Code, attempts.Load())
		}
		assertPublicLiveReleased(t, h)
	}
}
