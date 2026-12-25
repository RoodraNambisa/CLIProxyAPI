package sentinel

import (
	"encoding/json"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

type sentinelSequenceReader struct {
	next byte
}

func (reader *sentinelSequenceReader) Read(buffer []byte) (int, error) {
	value := reader.next
	for index := range buffer {
		buffer[index] = value
	}
	reader.next++
	return len(buffer), nil
}

func TestSentinelBrowserProfilesMatchEnvironmentCatalog(t *testing.T) {
	if sentinelBrowserFingerprintSlots != browserprofile.VariantsPerPersona {
		t.Fatalf("fingerprint slots = %d, environment slots = %d", sentinelBrowserFingerprintSlots, browserprofile.VariantsPerPersona)
	}
	seen := make(map[string]struct{}, len(browserprofile.Entries(browserprofile.Version))*browserprofile.VariantsPerPersona)
	for _, entry := range browserprofile.Entries(browserprofile.Version) {
		for slot := 0; slot < browserprofile.VariantsPerPersona; slot++ {
			profile := sentinelBrowserProfileForSlot(entry.Persona, slot)
			if profile.version != browserprofile.EnvironmentVersion || profile.slot != slot {
				t.Fatalf("profile %q/%d identity = %s/%s/%d", entry.Persona.CatalogID, slot, profile.version, profile.catalogID, profile.slot)
			}
			if _, ok := browserprofile.Slot(entry.Persona, browserprofile.EnvironmentIdentity{CatalogVersion: profile.version, CatalogID: profile.catalogID}); !ok {
				t.Fatalf("profile %q is not valid for %q", profile.catalogID, entry.Persona.CatalogID)
			}
			if _, exists := seen[profile.catalogID]; exists {
				t.Fatalf("duplicate environment profile %q", profile.catalogID)
			}
			seen[profile.catalogID] = struct{}{}
			if profile.platform != entry.Platform || profile.webGLVendor != entry.WebGLVendor || profile.webGLRenderer != entry.WebGLRenderer {
				t.Fatalf("profile %q crossed hardware families: %#v", profile.catalogID, profile)
			}
			if profile.screenWidth != entry.Persona.ScreenWidth || profile.screenHeight != entry.Persona.ScreenHeight ||
				profile.hardwareConcurrency != entry.Persona.HardwareConcurrency || profile.devicePixelRatio != entry.DevicePixelRatio ||
				profile.deviceMemory != entry.DeviceMemory || profile.colorDepth != entry.ColorDepth {
				t.Fatalf("profile %q changed fixed family attributes: %#v", profile.catalogID, profile)
			}
			if profile.innerWidth < 1 || profile.innerWidth > profile.availWidth || profile.innerHeight < 1 || profile.innerHeight > profile.availHeight {
				t.Fatalf("profile %q has invalid viewport: %#v", profile.catalogID, profile)
			}
			if profile.outerWidth < profile.innerWidth || profile.outerWidth > profile.availWidth ||
				profile.outerHeight < profile.innerHeight || profile.outerHeight > profile.availHeight {
				t.Fatalf("profile %q has invalid outer window: %#v", profile.catalogID, profile)
			}
		}
	}
	if len(seen) != 2048 {
		t.Fatalf("environment catalog has %d entries, want 2048", len(seen))
	}
}

func TestSentinelBrowserProfilePreservesOriginalSlots(t *testing.T) {
	entry := browserprofile.Entries(browserprofile.V2Version)[0]
	profile := sentinelBrowserProfileForSlot(entry.Persona, 17)
	if profile.innerWidth != scaleBrowserViewport(entry.InnerWidth, 92, 640, entry.AvailWidth) ||
		profile.innerHeight != scaleBrowserViewport(entry.InnerHeight, 96, 480, entry.AvailHeight) ||
		profile.jsHeapSizeLimit != sentinelBrowserHeapProfiles[2] {
		t.Fatalf("persisted e17 profile changed: %#v", profile)
	}
	identity := browserprofile.EnvironmentIdentity{CatalogVersion: browserprofile.EnvironmentVersion, CatalogID: entry.Persona.CatalogID + "-e17"}
	if slot, ok := browserprofile.Slot(entry.Persona, identity); !ok || slot != 17 {
		t.Fatalf("persisted v2 environment resolved to %d/%v", slot, ok)
	}
}

func TestSentinelBrowserProfilePreservesFirstV3ExpansionSlots(t *testing.T) {
	entry := browserprofile.Entries(browserprofile.Version)[0]
	tests := []struct {
		slot          int
		widthPercent  int
		heightPercent int
		heapIndex     int
	}{
		{slot: 0, widthPercent: 100, heightPercent: 100, heapIndex: 0},
		{slot: 31, widthPercent: 72, heightPercent: 64, heapIndex: 3},
		{slot: 32, widthPercent: 96, heightPercent: 92, heapIndex: 0},
		{slot: 63, widthPercent: 66, heightPercent: 60, heapIndex: 3},
	}
	for _, test := range tests {
		profile := sentinelBrowserProfileForSlot(entry.Persona, test.slot)
		if profile.innerWidth != scaleBrowserViewport(entry.InnerWidth, test.widthPercent, 640, entry.AvailWidth) ||
			profile.innerHeight != scaleBrowserViewport(entry.InnerHeight, test.heightPercent, 480, entry.AvailHeight) ||
			profile.jsHeapSizeLimit != sentinelBrowserHeapProfiles[test.heapIndex] {
			t.Fatalf("persisted e%02d profile changed: %#v", test.slot, profile)
		}
	}
}

func TestSentinelBrowserProfilesAreDistinctWithinPersona(t *testing.T) {
	entry := browserprofile.Entries(browserprofile.Version)[0]
	seen := make(map[[3]float64]int, browserprofile.VariantsPerPersona)
	for slot := 0; slot < browserprofile.VariantsPerPersona; slot++ {
		profile := sentinelBrowserProfileForSlot(entry.Persona, slot)
		signature := [3]float64{float64(profile.innerWidth), float64(profile.innerHeight), profile.jsHeapSizeLimit}
		if previous, exists := seen[signature]; exists {
			t.Fatalf("slots %d and %d have the same runtime environment: %#v", previous, slot, profile)
		}
		seen[signature] = slot
	}
}

func TestSentinelBrowserProfileUsesPersistedEnvironmentIdentity(t *testing.T) {
	for _, entry := range browserprofile.Entries(browserprofile.Version) {
		identity := browserprofile.IdentityForSlot(entry.Persona, 17)
		environment := ConversationTurnstileEnvironment{
			Persona:            entry.Persona,
			BrowserEnvironment: identity,
			DeviceID:           "11111111-2222-4333-8444-555555555555",
		}
		first := resolveSentinelBrowserProfile(environment)
		environment.DeviceID = "11111111-2222-4333-8444-666666666666"
		second := resolveSentinelBrowserProfile(environment)
		if first != second {
			t.Fatalf("environment %q changed with device ID: %#v != %#v", identity.CatalogID, first, second)
		}
		if first.catalogID != identity.CatalogID || first.slot != 17 {
			t.Fatalf("environment %q resolved to %q/%d", identity.CatalogID, first.catalogID, first.slot)
		}
	}
}

func TestSentinelBrowserEnvironmentUsesCanonicalPersona(t *testing.T) {
	legacy := browserprofile.Persona{
		Profile:             "chrome_144",
		UserAgent:           "Mozilla/5.0 (X11; Linux x86_64) Chrome/144.0.0.0",
		AcceptLanguage:      "de-DE",
		Language:            "de-DE",
		Platform:            "Linux x86_64",
		ScreenWidth:         800,
		ScreenHeight:        600,
		HardwareConcurrency: 2,
	}
	environment := ConversationTurnstileEnvironment{Persona: legacy, DeviceID: "legacy-device"}
	profile := resolveSentinelBrowserProfile(environment)
	if _, ok := browserprofile.Slot(browserprofile.Entries(browserprofile.Version)[0].Persona, browserprofile.EnvironmentIdentity{CatalogVersion: profile.version, CatalogID: profile.catalogID}); !ok {
		t.Fatalf("legacy runtime profile = %q", profile.catalogID)
	}
	values, _, _ := normalizeConversationTurnstileEnvironment(environment, testTime())
	want := browserprofile.Entries(browserprofile.Version)[0].Persona
	if values["window.navigator.userAgent"] != want.UserAgent ||
		values["window.navigator.platform"] != want.Platform ||
		values["window.screen.width"] != want.ScreenWidth ||
		values["window.screen.height"] != want.ScreenHeight ||
		values["window.navigator.hardwareConcurrency"] != want.HardwareConcurrency {
		t.Fatalf("legacy environment was not canonicalized: %#v", values)
	}
}

func TestSentinelRuntimeBootstrapSharesCatalogSnapshot(t *testing.T) {
	startedAt := time.Unix(1_700_000_000, 123_000_000)
	random := &sentinelSequenceReader{}
	manager := &RuntimeManager{
		random: random,
		now:    func() time.Time { return startedAt },
	}
	entry := browserprofile.Entries(browserprofile.Version)[6]
	identity := browserprofile.IdentityForSlot(entry.Persona, 23)
	environment := ConversationTurnstileEnvironment{
		Persona:            entry.Persona,
		BrowserEnvironment: identity,
		DeviceID:           "11111111-2222-4333-8444-555555555555",
		PageStartedAt:      startedAt,
	}
	request := SDKRequest{Environment: environment}
	source := &sentinelSourceCacheEntry{url: "https://sentinel.openai.com/sentinel/test/sdk.js"}

	first := decodeSentinelRuntimeBootstrap(t, manager, request, source)
	second := decodeSentinelRuntimeBootstrap(t, manager, request, source)
	profile := resolveSentinelBrowserProfile(environment)
	for key, want := range map[string]any{
		"device_id":           environment.DeviceID,
		"user_agent":          entry.Persona.UserAgent,
		"language":            entry.Persona.Language,
		"platform":            entry.Persona.Platform,
		"fingerprint_version": browserprofile.EnvironmentVersion,
		"fingerprint_catalog": identity.CatalogID,
		"fingerprint_slot":    float64(profile.slot),
		"webgl_vendor":        profile.webGLVendor,
		"webgl_renderer":      profile.webGLRenderer,
		"screen_avail_left":   float64(profile.availLeft),
		"screen_avail_top":    float64(profile.availTop),
		"device_memory":       profile.deviceMemory,
		"page_started_at_ms":  float64(startedAt.UnixNano()) / float64(time.Millisecond),
	} {
		if first[key] != want || second[key] != want {
			t.Fatalf("bootstrap %q changed: first=%#v second=%#v want=%#v", key, first[key], second[key], want)
		}
	}
	wantLanguages := make([]any, len(browserprofile.NavigatorLanguages(entry.Persona)))
	for index, language := range browserprofile.NavigatorLanguages(entry.Persona) {
		wantLanguages[index] = language
	}
	if !reflect.DeepEqual(first["languages"], wantLanguages) || !reflect.DeepEqual(second["languages"], wantLanguages) {
		t.Fatalf("bootstrap languages = first:%#v second:%#v want:%#v", first["languages"], second["languages"], wantLanguages)
	}
	if first["random_b64"] == second["random_b64"] {
		t.Fatalf("page random pool did not change: %q", first["random_b64"])
	}
}

func decodeSentinelRuntimeBootstrap(t *testing.T, manager *RuntimeManager, request SDKRequest, source *sentinelSourceCacheEntry) map[string]any {
	t.Helper()
	payload, err := manager.runtimeBootstrap(request, source)
	if err != nil {
		t.Fatalf("runtimeBootstrap() error = %v", err)
	}
	var decoded map[string]any
	if err = json.Unmarshal([]byte(payload), &decoded); err != nil {
		t.Fatalf("decode runtime bootstrap: %v", err)
	}
	return decoded
}

var _ io.Reader = (*sentinelSequenceReader)(nil)

func testTime() time.Time {
	return time.Unix(1_700_000_000, 0)
}
