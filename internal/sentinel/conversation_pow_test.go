package sentinel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func TestParseConversationPoWResources(t *testing.T) {
	sources, build := ParseConversationPoWResources([]byte(`<html data-build="fallback"><script src="/c/abc/_next/static/a.js"></script></html>`))
	if len(sources) != 1 || sources[0] != "/c/abc/_next/static/a.js" {
		t.Fatalf("sources = %v", sources)
	}
	if build != "c/abc/_" {
		t.Fatalf("build = %q", build)
	}
}

func TestParseConversationSentinelSDKResource(t *testing.T) {
	resource := ParseConversationSentinelSDKResource([]byte(`<html><script src="/c/a.js"></script><script integrity="sha384-ignore sha256-c2VudGluZWw=" src="/sentinel/20260721/sdk.js"></script></html>`))
	if resource.URL != "/sentinel/20260721/sdk.js" || resource.SHA256 != "sha256-c2VudGluZWw=" || !resource.IntegrityRequired {
		t.Fatalf("resource = %+v", resource)
	}
	resource = ParseConversationSentinelSDKResource([]byte(`<script integrity="sha384-c2VudGluZWw=" src="/sentinel/20260721/sdk.js"></script>`))
	if resource.URL == "" || resource.SHA256 != "" || !resource.IntegrityRequired {
		t.Fatalf("unsupported-integrity resource = %+v", resource)
	}
	resource = ParseConversationSentinelSDKResource([]byte(`<script integrity="sha256-b2xk sha384-ignore sha256-bmV3 sha256-b2xk" src="/sentinel/20260721/sdk.js"></script>`))
	if resource.SHA256 != "sha256-b2xk sha256-bmV3" {
		t.Fatalf("multi-hash resource = %+v", resource)
	}
	resource = ParseConversationSentinelSDKResource([]byte(`<script integrity="SHA256-AbCd sha256-aBcD" src="/sentinel/20260721/sdk.js"></script>`))
	if resource.SHA256 != "SHA256-AbCd sha256-aBcD" {
		t.Fatalf("case-sensitive hash resource = %+v", resource)
	}
	backendResource := ParseConversationSentinelSDKResource([]byte(`<script src="/backend-api/sentinel/20260721f9f6/sdk.js"></script>`))
	if backendResource.URL != "/backend-api/sentinel/20260721f9f6/sdk.js" {
		t.Fatalf("backend resource = %+v", backendResource)
	}
	if backendResource.IntegrityRequired {
		t.Fatalf("backend resource unexpectedly requires integrity = %+v", backendResource)
	}
	if empty := ParseConversationSentinelSDKResource([]byte(`<script src="/c/a.js"></script>`)); empty != (ConversationSentinelSDKResource{}) {
		t.Fatalf("unexpected resource = %+v", empty)
	}
	if spoofed := ParseConversationSentinelSDKResource([]byte(`<script integrity="sha256-c2VudGluZWw=" src="/assets/sdk.js?next=/sentinel/test/sdk.js"></script>`)); spoofed != (ConversationSentinelSDKResource{}) {
		t.Fatalf("query-spoofed resource = %+v", spoofed)
	}
	if nested := ParseConversationSentinelSDKResource([]byte(`<script src="/backend-api/sentinel/20260721/nested/sdk.js"></script>`)); nested != (ConversationSentinelSDKResource{}) {
		t.Fatalf("nested resource = %+v", nested)
	}
	resource = ParseConversationSentinelSDKResource([]byte(`<script src="https://example.com/sentinel/20260720/sdk.js"></script><script src="https://sentinel.openai.com/sentinel/20260721/sdk.js"></script>`))
	if resource.URL != "https://sentinel.openai.com/sentinel/20260721/sdk.js" {
		t.Fatalf("resource after untrusted candidate = %+v", resource)
	}
	for _, invalidPath := range []string{
		"//sentinel/20260721/sdk.js",
		"http://sentinel.openai.com/sentinel/20260721/sdk.js",
		"https://user@sentinel.openai.com/sentinel/20260721/sdk.js",
		"https://sentinel.openai.com:8443/sentinel/20260721/sdk.js",
		"https://example.com/sentinel/20260721/sdk.js",
		"/sentinel/20260721/sdk.js/",
		"/Sentinel/20260721/sdk.js",
		"/sentinel/20260721/SDK.js",
		"/sentinel/20260721/sdk.js?cache=1",
		"/sentinel/20260721/sdk.js#fragment",
	} {
		resource := ParseConversationSentinelSDKResource([]byte(`<script src="` + invalidPath + `"></script>`))
		if resource != (ConversationSentinelSDKResource{}) {
			t.Fatalf("resource for %q = %+v", invalidPath, resource)
		}
	}
}

func TestDefaultConversationSentinelSDKResourceUsesPinnedIntegrity(t *testing.T) {
	resource := DefaultConversationSentinelSDKResource()
	if resource.URL != sentinelSDKURL || resource.SHA256 != sentinelSDKSHA256 || !resource.IntegrityRequired {
		t.Fatalf("resource = %+v", resource)
	}
}

func TestBuildConversationRequirementsTokenUsesTwentyFiveItems(t *testing.T) {
	token, err := BuildConversationRequirementsToken(browserprofile.DefaultPersona(), []string{"/sdk.js"}, "build", zeroReader{}, func() time.Time {
		return time.Unix(1_700_000_000, 0)
	})
	if err != nil {
		t.Fatalf("BuildConversationRequirementsToken() error = %v", err)
	}
	if !strings.HasPrefix(token, "gAAAAAC") {
		t.Fatalf("token = %q", token)
	}
	payload, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(token, "gAAAAAC"))
	if err != nil {
		t.Fatalf("decode token: %v", err)
	}
	var config []any
	if err := json.Unmarshal(payload, &config); err != nil {
		t.Fatalf("decode config: %v", err)
	}
	if len(config) != 25 {
		t.Fatalf("config items = %d, want 25", len(config))
	}
}

func TestConversationPoWUsesBrowserEnvironmentSnapshot(t *testing.T) {
	persona := browserprofile.Entries(browserprofile.V2Version)[0].Persona
	decode := func(slot int) []any {
		t.Helper()
		environment := ConversationTurnstileEnvironment{
			Persona:            persona,
			BrowserEnvironment: browserprofile.IdentityForSlot(persona, slot),
			DeviceID:           "stable-device",
		}
		token, err := BuildConversationRequirementsTokenWithEnvironment(
			environment, []string{"/sdk.js"}, "build", zeroReader{}, func() time.Time { return time.Unix(1_700_000_000, 0) },
		)
		if err != nil {
			t.Fatalf("BuildConversationRequirementsTokenWithEnvironment() error = %v", err)
		}
		payload, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(token, "gAAAAAC"))
		if err != nil {
			t.Fatalf("decode token: %v", err)
		}
		var config []any
		if err = json.Unmarshal(payload, &config); err != nil {
			t.Fatalf("decode config: %v", err)
		}
		return config
	}

	first := decode(0)
	second := decode(8)
	if first[2] == second[2] {
		t.Fatalf("heap profile did not follow browser environment: %#v == %#v", first[2], second[2])
	}
	if first[0] != second[0] || first[4] != second[4] || first[16] != second[16] {
		t.Fatalf("browser environment changed fixed transport family fields: first=%#v second=%#v", first, second)
	}
}

func TestConversationPoWBuildersAcceptNilRandomReader(t *testing.T) {
	if _, err := BuildConversationRequirementsToken(browserprofile.DefaultPersona(), nil, "", nil, time.Now); err != nil {
		t.Fatalf("BuildConversationRequirementsToken() error = %v", err)
	}
	if _, err := BuildConversationProofToken(context.Background(), "seed", "ff", browserprofile.DefaultPersona(), nil, "", nil, time.Now); err != nil {
		t.Fatalf("BuildConversationProofToken() error = %v", err)
	}
}

func TestBuildConversationProofTokenSolvesEasyChallenge(t *testing.T) {
	token, err := BuildConversationProofToken(context.Background(), "seed", "ff", browserprofile.DefaultPersona(), []string{"/sdk.js"}, "", zeroReader{}, func() time.Time {
		return time.Unix(1_700_000_000, 0)
	})
	if err != nil {
		t.Fatalf("BuildConversationProofToken() error = %v", err)
	}
	if !strings.HasPrefix(token, "gAAAAAB") {
		t.Fatalf("token = %q", token)
	}
	payload, err := base64.StdEncoding.DecodeString(strings.TrimSuffix(strings.TrimPrefix(token, "gAAAAAB"), "~S"))
	if err != nil {
		t.Fatalf("decode proof token: %v", err)
	}
	var config []any
	if err := json.Unmarshal(payload, &config); err != nil {
		t.Fatalf("decode proof config: %v; payload=%s", err, payload)
	}
	if len(config) != 25 {
		t.Fatalf("proof config items = %d, want 25", len(config))
	}
}

func TestConversationProofMatchesObservedWebHashAndSuffix(t *testing.T) {
	for _, tc := range []struct{ input, digest string }{
		{"", "ab3e7c0b"},
		{"hello", "888d766e"},
		{"seedWzEsMiwzXQ==", "ff68e72d"},
		{"种子", "ad406102"},
		{"seed😀", "86bab83e"},
	} {
		if got := fnv1a32(tc.input); got != tc.digest {
			t.Fatalf("observed web hash for %q = %q, want %q", tc.input, got, tc.digest)
		}
	}
	const seed, difficulty = "fixture-seed", "0f"
	clock := func() time.Time { return time.Unix(1_700_000_000, 0) }
	token, err := buildConversationProofToken(context.Background(), seed, difficulty, browserprofile.DefaultPersona(), []string{"/sdk.js"}, "build", zeroReader{}, clock, clock)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(token, "gAAAAAB") || !strings.HasSuffix(token, "~S") {
		t.Fatal("conversation proof must use the observed prefix and success suffix")
	}
	encoded := strings.TrimSuffix(strings.TrimPrefix(token, "gAAAAAB"), "~S")
	if hash := fnv1a32(seed + encoded); hash[:len(difficulty)] > difficulty {
		t.Fatal("conversation proof does not satisfy the observed web hash condition")
	}
}

func TestBuildConversationProofTokenSupportsOddNibbleDifficulty(t *testing.T) {
	token, err := BuildConversationProofToken(context.Background(), "seed", "f", browserprofile.DefaultPersona(), nil, "", zeroReader{}, time.Now)
	if err != nil {
		t.Fatalf("BuildConversationProofToken() error = %v", err)
	}
	if !strings.HasPrefix(token, "gAAAAAB") {
		t.Fatalf("token = %q", token)
	}
}

func TestBuildConversationProofTokenRecordsElapsedSolveTime(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	times := []time.Time{base, base.Add(7 * time.Millisecond)}
	index := 0
	monotonicNow := func() time.Time {
		if index >= len(times) {
			return times[len(times)-1]
		}
		current := times[index]
		index++
		return current
	}
	token, err := buildConversationProofToken(
		context.Background(), "seed", "f", browserprofile.DefaultPersona(), []string{"/sdk.js"}, "",
		zeroReader{}, func() time.Time { return base }, monotonicNow,
	)
	if err != nil {
		t.Fatalf("buildConversationProofToken() error = %v", err)
	}
	payload, err := base64.StdEncoding.DecodeString(strings.TrimSuffix(strings.TrimPrefix(token, "gAAAAAB"), "~S"))
	if err != nil {
		t.Fatalf("decode proof token: %v", err)
	}
	var config []any
	if err := json.Unmarshal(payload, &config); err != nil {
		t.Fatalf("decode proof config: %v", err)
	}
	if got := config[3]; got != float64(0) {
		t.Fatalf("attempt = %#v, want 0", got)
	}
	if got := config[9]; got != float64(7) {
		t.Fatalf("elapsed milliseconds = %#v, want 7", got)
	}
}

func TestBuildConversationProofTokenRejectsOversizedDifficulty(t *testing.T) {
	_, err := BuildConversationProofToken(context.Background(), "seed", strings.Repeat("f", 9), browserprofile.DefaultPersona(), nil, "", zeroReader{}, time.Now)
	if err == nil || !strings.Contains(err.Error(), "digest length") {
		t.Fatalf("BuildConversationProofToken() error = %v", err)
	}
}

func TestBuildConversationProofTokenObservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := BuildConversationProofToken(ctx, "seed", strings.Repeat("0", 8), browserprofile.DefaultPersona(), nil, "", zeroReader{}, time.Now)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("BuildConversationProofToken() error = %v, want context.Canceled", err)
	}
}

func TestConversationPoWPerformanceClockIsConsistent(t *testing.T) {
	now := time.Unix(1_700_000_000, 42_000_000)
	token, err := BuildConversationRequirementsToken(browserprofile.DefaultPersona(), []string{"/sdk.js"}, "build", zeroReader{}, func() time.Time {
		return now
	})
	if err != nil {
		t.Fatalf("BuildConversationRequirementsToken() error = %v", err)
	}
	payload, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(token, "gAAAAAC"))
	if err != nil {
		t.Fatalf("decode token: %v", err)
	}
	var config []any
	if err := json.Unmarshal(payload, &config); err != nil {
		t.Fatalf("decode config: %v", err)
	}
	performanceNow, _ := config[13].(float64)
	timeOrigin, _ := config[17].(float64)
	currentMilliseconds := float64(now.UnixNano()) / float64(time.Millisecond)
	if delta := math.Abs(timeOrigin + performanceNow - currentMilliseconds); delta > 0.001 {
		t.Fatalf("timeOrigin + performance.now delta = %fms", delta)
	}
}

func BenchmarkBuildConversationProofToken(b *testing.B) {
	for range b.N {
		if _, err := BuildConversationProofToken(context.Background(), "seed", "f", browserprofile.DefaultPersona(), nil, "", zeroReader{}, time.Now); err != nil {
			b.Fatal(err)
		}
	}
}
