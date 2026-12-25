package chatgptweb

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func TestPersonaCatalogV2IsCoherent(t *testing.T) {
	if len(browserprofile.Entries(browserprofile.V2Version)) != 8 {
		t.Fatalf("catalog entries = %d, want 8", len(browserprofile.Entries(browserprofile.V2Version)))
	}
	seen := make(map[string]struct{}, len(browserprofile.Entries(browserprofile.V2Version)))
	for index := range browserprofile.Entries(browserprofile.V2Version) {
		entry := browserprofile.Entries(browserprofile.V2Version)[index]
		persona := entry.Persona
		if persona.CatalogVersion != browserprofile.V2Version || persona.CatalogID == "" {
			t.Fatalf("entry %d identity = %q/%q", index, persona.CatalogVersion, persona.CatalogID)
		}
		if _, exists := seen[persona.CatalogID]; exists {
			t.Fatalf("duplicate catalog ID %q", persona.CatalogID)
		}
		seen[persona.CatalogID] = struct{}{}
		if persona.Profile != "chrome_146" || chromeMajor(persona.UserAgent) != "146" {
			t.Fatalf("entry %q transport/UA = %q/%q", persona.CatalogID, persona.Profile, persona.UserAgent)
		}
		switch entry.Platform {
		case browserprofile.PlatformMac:
			if persona.Platform != "MacIntel" || !strings.Contains(persona.UserAgent, "Macintosh") ||
				!strings.Contains(entry.WebGLRenderer, "Apple") {
				t.Fatalf("entry %q has incoherent macOS fields", persona.CatalogID)
			}
		case browserprofile.PlatformWindows:
			if persona.Platform != "Win32" || !strings.Contains(persona.UserAgent, "Windows NT") ||
				!strings.Contains(entry.WebGLRenderer, "Direct3D11") {
				t.Fatalf("entry %q has incoherent Windows fields", persona.CatalogID)
			}
		default:
			t.Fatalf("entry %q has unsupported platform %d", persona.CatalogID, entry.Platform)
		}
		if entry.DeviceMemory > 8 || entry.DevicePixelRatio <= 0 || entry.ColorDepth <= 0 {
			t.Fatalf("entry %q has invalid browser capacity", persona.CatalogID)
		}
	}
}

func TestPersonaCatalogV3LocalePackMatchesHeadersAndNavigator(t *testing.T) {
	seen := make(map[string]struct{})
	for _, entry := range browserprofile.Entries(browserprofile.Version) {
		persona := entry.Persona
		if _, exists := seen[persona.Language]; exists {
			continue
		}
		seen[persona.Language] = struct{}{}
		client, errClient := NewClient(persona, "", nil)
		if errClient != nil {
			t.Fatalf("NewClient(%q) error = %v", persona.Language, errClient)
		}
		request, errRequest := fhttp.NewRequest("GET", "https://chatgpt.com/", nil)
		if errRequest != nil {
			client.CloseIdleConnections()
			t.Fatalf("NewRequest(%q) error = %v", persona.Language, errRequest)
		}
		client.applyHeaders(request, nil)
		if request.Header.Get("Accept-Language") != persona.AcceptLanguage ||
			request.Header.Get("User-Agent") != persona.UserAgent ||
			!strings.Contains(request.Header.Get("Sec-Ch-Ua"), `v="146"`) {
			client.CloseIdleConnections()
			t.Fatalf("locale %q headers = %#v", persona.Language, request.Header)
		}
		client.CloseIdleConnections()

		values, _, _ := normalizeConversationTurnstileEnvironment(
			ConversationTurnstileEnvironment{Persona: persona},
			testTime(),
		)
		languages, ok := values["window.navigator.languages"].(*conversationTurnstileArray)
		wantLanguages := browserprofile.NavigatorLanguages(persona)
		wantValues := make([]any, len(wantLanguages))
		for index := range wantLanguages {
			wantValues[index] = wantLanguages[index]
		}
		if values["window.navigator.language"] != persona.Language || !ok ||
			!reflect.DeepEqual(languages.items, wantValues) {
			t.Fatalf("locale %q navigator = language:%#v languages:%#v", persona.Language,
				values["window.navigator.language"], languages)
		}
	}
	if len(seen) != 1 {
		t.Fatalf("tested locale packs = %d, want 1", len(seen))
	}
}

func TestPersonaCatalogV3HasCoherentChrome146Personas(t *testing.T) {
	if len(browserprofile.Entries(browserprofile.Version)) != 8 {
		t.Fatalf("catalog entries = %d, want 8", len(browserprofile.Entries(browserprofile.Version)))
	}
	seen := make(map[string]struct{}, len(browserprofile.Entries(browserprofile.Version)))
	languageCounts := make(map[string]int)
	wantLanguages := map[string]struct {
		acceptLanguage string
		navigator      []string
	}{
		"en-US": {acceptLanguage: "en-US,en;q=0.9", navigator: []string{"en-US", "en"}},
	}
	for index, entry := range browserprofile.Entries(browserprofile.Version) {
		persona := entry.Persona
		if persona.CatalogVersion != browserprofile.Version || persona.CatalogID == "" {
			t.Fatalf("entry %d identity = %q/%q", index, persona.CatalogVersion, persona.CatalogID)
		}
		if _, exists := seen[persona.CatalogID]; exists {
			t.Fatalf("duplicate catalog ID %q", persona.CatalogID)
		}
		seen[persona.CatalogID] = struct{}{}
		languageCounts[persona.Language]++
		locale, supportedLocale := wantLanguages[persona.Language]
		if persona.Profile != "chrome_146" || chromeMajor(persona.UserAgent) != "146" {
			t.Fatalf("entry %q transport/UA = %q/%q", persona.CatalogID, persona.Profile, persona.UserAgent)
		}
		if !supportedLocale || persona.AcceptLanguage != locale.acceptLanguage ||
			!slices.Equal(browserprofile.NavigatorLanguages(persona), locale.navigator) {
			t.Fatalf("entry %q locale = %q/%q/%v", persona.CatalogID, persona.Language,
				persona.AcceptLanguage, browserprofile.NavigatorLanguages(persona))
		}
		if _, ok := findTLSProfile(persona.Profile); !ok {
			t.Fatalf("entry %q has unsupported TLS profile %q", persona.CatalogID, persona.Profile)
		}
		switch entry.Platform {
		case browserprofile.PlatformMac:
			if persona.Platform != "MacIntel" || !strings.Contains(persona.UserAgent, "Macintosh") ||
				!strings.Contains(entry.WebGLRenderer, "Apple") {
				t.Fatalf("entry %q has incoherent macOS fields", persona.CatalogID)
			}
		case browserprofile.PlatformWindows:
			if persona.Platform != "Win32" || !strings.Contains(persona.UserAgent, "Windows NT") ||
				!strings.Contains(entry.WebGLRenderer, "Direct3D11") {
				t.Fatalf("entry %q has incoherent Windows fields", persona.CatalogID)
			}
		default:
			t.Fatalf("entry %q has unsupported platform %d", persona.CatalogID, entry.Platform)
		}
	}
	for language := range wantLanguages {
		if languageCounts[language] != len(browserprofile.Entries(browserprofile.V2Version)) {
			t.Fatalf("language %q entries = %d, want %d", language, languageCounts[language], len(browserprofile.Entries(browserprofile.V2Version)))
		}
	}
}

func TestCredentialPersonaSelectionIsStable(t *testing.T) {
	credential := &Credential{
		CredentialUID: "credential-uid",
		DeviceID:      "11111111-2222-4333-8444-555555555555",
		Persona: Persona{
			Profile:   "chrome_144_psk",
			UserAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/144.0.0.0",
			Platform:  "MacIntel",
		},
	}
	resolveCredentialPersona(credential, "auth-id")
	first := credential.Persona
	for iteration := 0; iteration < 10; iteration++ {
		resolveCredentialPersona(credential, "different-auth-id")
		if credential.Persona != first {
			t.Fatalf("persona changed: %#v != %#v", credential.Persona, first)
		}
	}
	if first.Profile != "chrome_146" || first.CatalogVersion != browserprofile.Version {
		t.Fatalf("legacy persona was not migrated: %#v", first)
	}
}

func TestCredentialPersonaPreservesPersistedV2Identity(t *testing.T) {
	want := browserprofile.Entries(browserprofile.V2Version)[3].Persona
	credential := &Credential{DeviceID: "stable-device", Persona: want}
	resolveCredentialPersona(credential, "different-seed")
	if credential.Persona != want {
		t.Fatalf("persisted v2 persona changed: %#v != %#v", credential.Persona, want)
	}
	if languages := browserprofile.NavigatorLanguages(credential.Persona); !slices.Equal(languages, []string{"en-US"}) {
		t.Fatalf("persisted v2 navigator languages changed: %#v", languages)
	}
}

func TestClientRejectsArbitraryPersonaByCanonicalizing(t *testing.T) {
	client, err := NewClient(Persona{
		Profile:   "firefox_120",
		UserAgent: "custom",
		Platform:  "Linux x86_64",
	}, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	persona := client.Persona()
	if persona.Profile != "chrome_146" || persona.CatalogVersion != browserprofile.Version || persona.CatalogID == "" {
		t.Fatalf("client persona = %#v", persona)
	}
}

func TestFindTLSProfileRestrictsProductionCatalogToChrome146(t *testing.T) {
	if _, ok := findTLSProfile("CHROME_146"); !ok {
		t.Fatal("Chrome 146 TLS profile is unsupported")
	}
	for _, name := range []string{"chrome_144", "chrome_144_psk", "chrome_145", "chrome_146_psk"} {
		if _, ok := findTLSProfile(name); ok {
			t.Fatalf("unvalidated TLS profile %q was accepted", name)
		}
	}
}
