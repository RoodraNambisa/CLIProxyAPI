package chatgptweb

import (
	"context"
	"net/http"
	"testing"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

func TestBrowserRegionSnapshotConsumersAndPersistence(t *testing.T) {
	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	before := client.Persona()
	snapshot := BrowserRegionSnapshot{Timezone: "Asia/Tokyo", OffsetMinutes: -540, Language: "ja-JP", OverrideLanguage: true}
	if err = client.SetBrowserRegion(snapshot); err != nil {
		t.Fatal(err)
	}
	req, _ := fhttp.NewRequest(http.MethodGet, "https://chatgpt.com/", nil)
	client.applyHeaders(req, map[string]string{"oai-language": "en-US", "accept-language": "en-US,en;q=0.9"})
	if req.Header.Get("Accept-Language") != "ja-JP,ja;q=0.9" || req.Header.Get("Oai-Language") != "ja-JP" {
		t.Fatal("headers ignored snapshot")
	}
	if client.Persona() != before || len(client.ExportCookies()) != 0 {
		t.Fatal("region overlay mutated persisted identity")
	}
	clone, err := client.CloneWithProxy("")
	if err != nil {
		t.Fatal(err)
	}
	defer clone.CloseIdleConnections()
	attempt, err := client.NewBootstrapAttempt(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer attempt.CloseIdleConnections()
	for _, copy := range []*Client{clone, attempt} {
		if locale := copy.BrowserLocale(); locale == nil || locale.Language != "ja-JP" {
			t.Fatal("clone lost locale")
		}
	}
	if err = client.SetBrowserRegion(BrowserRegionSnapshot{Timezone: "UTC", Language: "en-US", OverrideLanguage: true}); err == nil {
		t.Fatal("in-flight snapshot drifted")
	}
	opts := loginEnvironment(client, "", "fixture", BrowserEnvironmentIdentity{}, zeroReader{}, time.Now)
	if opts.Locale == nil || opts.Locale.Language != "ja-JP" || opts.Timezone.Name != "Asia/Tokyo" || opts.Timezone.OffsetMinutes != -540 || opts.Persona != before {
		t.Fatal("login lost the pinned region")
	}
}

func TestBrowserRegionLoginFlowFrozen(t *testing.T) {
	calls := 0
	service := NewService(Options{ResolveBrowserRegion: func(context.Context, string, Persona) BrowserRegionSnapshot {
		calls++
		return BrowserRegionSnapshot{Timezone: "Asia/Tokyo", OffsetMinutes: -540, Language: "ja-JP", OverrideLanguage: true}
	}})
	ctx := withBrowserRegionFlow(t.Context())
	for range 3 {
		client := &Client{persona: DefaultPersona()}
		if err := service.prepareBrowserRegionClient(ctx, client); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatal("login retries re-resolved environment")
	}
}

func TestBrowserRegionFallbackLanguageCannotChangeMidFlow(t *testing.T) {
	client := &Client{persona: DefaultPersona()}
	if err := client.SetBrowserRegion(BrowserRegionSnapshot{Timezone: "UTC"}); err != nil {
		t.Fatal(err)
	}
	if client.BrowserLocale() != nil {
		t.Fatal("fallback changed legacy locale encoding")
	}
	if err := client.SetBrowserRegion(BrowserRegionSnapshot{Timezone: "UTC", OverrideLanguage: true, Language: "ja-JP"}); err == nil {
		t.Fatal("late locale result changed a frozen fallback")
	}
	if client.BrowserLocale() != nil {
		t.Fatal("failed repin changed locale")
	}
}
