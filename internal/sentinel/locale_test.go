package sentinel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
)

func TestBrowserRegionConsumersShareLoginSnapshot(t *testing.T) {
	env := ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona(), Locale: &browserprofile.Locale{Language: "ja-JP"}, Timezone: "Asia/Tokyo", TimezoneOffsetMinutes: -540}
	fields, err := buildConversationPoWConfig(env, nil, "", zeroReader{}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if fields[7] != "ja-JP" || fields[8] != "ja-JP,ja" || !strings.Contains(fields[1].(string), "GMT+0900") {
		t.Fatalf("proof locale mismatch: %v", fields)
	}
	vm, _, _ := normalizeConversationTurnstileEnvironment(env, time.Now())
	if vm["window.navigator.language"] != "ja-JP" {
		t.Fatal("VM locale mismatch")
	}
	sentinel, err := NewLoginSession(fixtureLoginTransport{}, LoginOptions{DeviceID: "fixture", Persona: env.Persona, Locale: env.Locale, Timezone: browserprofile.Timezone{Name: env.Timezone, OffsetMinutes: env.TimezoneOffsetMinutes}, Reader: zeroReader{}, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	authFields, err := sentinel.generator.configuration()
	if err != nil {
		t.Fatal(err)
	}
	if authFields[8] != "ja-JP" || !strings.Contains(authFields[1].(string), "GMT+0900") {
		t.Fatal("login proof did not inherit snapshot")
	}
	remote := ComputeEnvironment(env).native(nil)
	if remote.Locale == nil || remote.Locale.Language != "ja-JP" || remote.Timezone != "Asia/Tokyo" {
		t.Fatal("RPC lost snapshot")
	}
}

func TestBrowserRegionSDKLanguage(t *testing.T) {
	manager := newSentinelRuntimeTestManager()
	defer manager.Close()
	request, sdk := sentinelRuntimeTestRequests(t, false)
	request.Environment.Locale = &browserprofile.Locale{Language: "ja-JP"}
	sdk.Environment = request.Environment
	source := strings.Replace(sentinelRuntimeTestSDK, `return "sdk-turnstile-token"`, `return JSON.stringify({language:navigator.language,languages:navigator.languages})`, 1)
	sdk.Fetcher = func(_ context.Context, target string, _ int64) ([]byte, string, string, error) {
		return []byte(source), "application/javascript", target, nil
	}
	result, err := manager.SolveTurnstile(t.Context(), request, sdk, nil)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Language  string   `json:"language"`
		Languages []string `json:"languages"`
	}
	if json.Unmarshal([]byte(result), &got) != nil || got.Language != "ja-JP" || strings.Join(got.Languages, ",") != "ja-JP,ja" {
		t.Fatalf("SDK lost locale: %s", result)
	}
}

func TestBrowserRegionRemoteCapability(t *testing.T) {
	server, _ := computeTestServer(t)
	for _, legacy := range []bool{false, true} {
		endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, r)
			var body map[string]any
			_ = json.Unmarshal(recorder.Body.Bytes(), &body)
			if legacy {
				delete(body, "capabilities")
			}
			w.WriteHeader(recorder.Code)
			_ = json.NewEncoder(w).Encode(body)
		}))
		pool := computeTestPool(t, sentinelconfig.Node{Name: "fixture", URL: endpoint.URL, APIKey: "key-a"})
		input := computeTestInput()
		input.Environment.Locale = &browserprofile.Locale{Language: "ja-JP"}
		session, err := pool.Begin(t.Context(), "images", input, ComputeHooks{})
		if legacy {
			if err == nil || classifyComputeError(err).Code != "unsupported_browser_region" {
				t.Fatalf("old node silently ignored locale: %v", err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			session.Close()
		}
		pool.Close()
		endpoint.Close()
	}
}
