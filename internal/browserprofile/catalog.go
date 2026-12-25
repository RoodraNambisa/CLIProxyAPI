package browserprofile

import (
	"crypto/sha256"
	"slices"
	"strings"
)

const (
	V2Version = "v2"
	Version   = "v3"
)

type Entry struct {
	Persona          Persona
	Platform         Platform
	WebGLVendor      string
	WebGLRenderer    string
	AvailLeft        int
	AvailTop         int
	AvailWidth       int
	AvailHeight      int
	InnerWidth       int
	InnerHeight      int
	DevicePixelRatio float64
	DeviceMemory     float64
	JSHeapSizeLimit  float64
	ColorDepth       int
	MaxTouchPoints   int
}

const (
	chrome146MacUserAgent = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
	chrome146WinUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
)

// personaCatalogV2 is immutable. Its order is part of the stable credential
// mapping and must not be changed after release.
var personaCatalogV2 = [...]Entry{
	newPersonaCatalogEntry(
		"c146-mac-m1-1440", chrome146MacUserAgent, "MacIntel", 1440, 900, 8,
		PlatformMac,
		"Google Inc. (Apple)", "ANGLE (Apple, ANGLE Metal Renderer: Apple M1, Unspecified Version)",
		0, 25, 1440, 847, 1440, 775, 2, 8, 4_294_967_296, 30,
	),
	newPersonaCatalogEntry(
		"c146-mac-m2-1470", chrome146MacUserAgent, "MacIntel", 1470, 956, 8,
		PlatformMac,
		"Google Inc. (Apple)", "ANGLE (Apple, ANGLE Metal Renderer: Apple M2, Unspecified Version)",
		0, 25, 1470, 843, 1470, 771, 2, 8, 4_294_967_296, 30,
	),
	newPersonaCatalogEntry(
		"c146-mac-m3p-1728", chrome146MacUserAgent, "MacIntel", 1728, 1117, 12,
		PlatformMac,
		"Google Inc. (Apple)", "ANGLE (Apple, ANGLE Metal Renderer: Apple M3 Pro, Unspecified Version)",
		0, 25, 1728, 1004, 1728, 932, 2, 8, 4_294_967_296, 30,
	),
	newPersonaCatalogEntry(
		"c146-mac-m4p-1512", chrome146MacUserAgent, "MacIntel", 1512, 982, 14,
		PlatformMac,
		"Google Inc. (Apple)", "ANGLE (Apple, ANGLE Metal Renderer: Apple M4 Pro, Unspecified Version)",
		0, 25, 1512, 929, 1512, 857, 2, 8, 4_294_967_296, 30,
	),
	newPersonaCatalogEntry(
		"c146-win-uhd-1366", chrome146WinUserAgent, "Win32", 1366, 768, 8,
		PlatformWindows,
		"Google Inc. (Intel)", "ANGLE (Intel, Intel(R) UHD Graphics 620 Direct3D11 vs_5_0 ps_5_0, D3D11)",
		0, 0, 1366, 728, 1366, 656, 1, 8, 4_294_967_296, 24,
	),
	newPersonaCatalogEntry(
		"c146-win-iris-1536", chrome146WinUserAgent, "Win32", 1536, 864, 12,
		PlatformWindows,
		"Google Inc. (Intel)", "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)",
		0, 0, 1536, 824, 1536, 752, 1.25, 8, 4_294_967_296, 24,
	),
	newPersonaCatalogEntry(
		"c146-win-rtx3060-1920", chrome146WinUserAgent, "Win32", 1920, 1080, 16,
		PlatformWindows,
		"Google Inc. (NVIDIA)", "ANGLE (NVIDIA, NVIDIA GeForce RTX 3060 Direct3D11 vs_5_0 ps_5_0, D3D11)",
		0, 0, 1920, 1040, 1920, 968, 1, 8, 4_294_967_296, 24,
	),
	newPersonaCatalogEntry(
		"c146-win-rtx4060-2560", chrome146WinUserAgent, "Win32", 2560, 1440, 16,
		PlatformWindows,
		"Google Inc. (NVIDIA)", "ANGLE (NVIDIA, NVIDIA GeForce RTX 4060 Direct3D11 vs_5_0 ps_5_0, D3D11)",
		0, 0, 2560, 1400, 2560, 1328, 1, 8, 4_294_967_296, 24,
	),
}

func newPersonaCatalogEntry(
	id, userAgent, platform string,
	width, height, hardwareConcurrency int,
	browserPlatform Platform,
	webGLVendor, webGLRenderer string,
	availLeft, availTop, availWidth, availHeight, innerWidth, innerHeight int,
	devicePixelRatio, deviceMemory, jsHeapSizeLimit float64,
	colorDepth int,
) Entry {
	return Entry{
		Persona: Persona{
			CatalogVersion:      V2Version,
			CatalogID:           id,
			Profile:             "chrome_146",
			UserAgent:           userAgent,
			AcceptLanguage:      "en-US,en;q=0.9",
			Language:            "en-US",
			Platform:            platform,
			ScreenWidth:         width,
			ScreenHeight:        height,
			HardwareConcurrency: hardwareConcurrency,
		},
		Platform:         browserPlatform,
		WebGLVendor:      webGLVendor,
		WebGLRenderer:    webGLRenderer,
		AvailLeft:        availLeft,
		AvailTop:         availTop,
		AvailWidth:       availWidth,
		AvailHeight:      availHeight,
		InnerWidth:       innerWidth,
		InnerHeight:      innerHeight,
		DevicePixelRatio: devicePixelRatio,
		DeviceMemory:     deviceMemory,
		JSHeapSizeLimit:  jsHeapSizeLimit,
		ColorDepth:       colorDepth,
		MaxTouchPoints:   0,
	}
}

type personaLocalePack struct {
	id             string
	acceptLanguage string
	language       string
}

var personaCatalogV3 = buildPersonaCatalogV3()

func buildPersonaCatalogV3() []Entry {
	locales := [...]personaLocalePack{
		{id: "en-us", acceptLanguage: "en-US,en;q=0.9", language: "en-US"},
	}
	entries := make([]Entry, 0, len(locales)*len(personaCatalogV2))
	for _, locale := range locales {
		for _, base := range personaCatalogV2 {
			entry := base
			entry.Persona.CatalogVersion = Version
			entry.Persona.CatalogID = "c146-" + locale.id + "-" + strings.TrimPrefix(base.Persona.CatalogID, "c146-")
			entry.Persona.Profile = "chrome_146"
			entry.Persona.AcceptLanguage = locale.acceptLanguage
			entry.Persona.Language = locale.language
			entries = append(entries, entry)
		}
	}
	return entries
}

func NavigatorLanguages(persona Persona) []string {
	persona = CanonicalPersona(persona)
	if strings.EqualFold(persona.CatalogVersion, V2Version) {
		if language := strings.TrimSpace(persona.Language); language != "" {
			return []string{language}
		}
		return []string{DefaultPersona().Language}
	}
	languages := make([]string, 0, 3)
	appendLanguage := func(value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		for _, existing := range languages {
			if strings.EqualFold(existing, value) {
				return
			}
		}
		languages = append(languages, value)
	}
	appendLanguage(persona.Language)
	for _, part := range strings.Split(persona.AcceptLanguage, ",") {
		appendLanguage(strings.SplitN(part, ";", 2)[0])
	}
	if len(languages) == 0 {
		appendLanguage(DefaultPersona().Language)
	}
	return languages
}

func personaCatalogEntries(version string) []Entry {
	switch strings.ToLower(strings.TrimSpace(version)) {
	case V2Version:
		return personaCatalogV2[:]
	case Version:
		return personaCatalogV3
	default:
		return nil
	}
}

func LookupID(version, id string) (Entry, bool) {
	id = strings.TrimSpace(id)
	entries := personaCatalogEntries(version)
	for index := range entries {
		if entries[index].Persona.CatalogID == id {
			return entries[index], true
		}
	}
	return Entry{}, false
}

func Lookup(persona Persona) (Entry, bool) {
	if entry, ok := LookupID(persona.CatalogVersion, persona.CatalogID); ok {
		return entry, true
	}
	for _, entries := range [][]Entry{personaCatalogV3, personaCatalogV2[:]} {
		for index := range entries {
			candidate := entries[index].Persona
			if strings.EqualFold(strings.TrimSpace(persona.Profile), candidate.Profile) &&
				strings.TrimSpace(persona.UserAgent) == candidate.UserAgent &&
				strings.TrimSpace(persona.AcceptLanguage) == candidate.AcceptLanguage &&
				strings.TrimSpace(persona.Language) == candidate.Language &&
				strings.EqualFold(strings.TrimSpace(persona.Platform), candidate.Platform) &&
				persona.ScreenWidth == candidate.ScreenWidth &&
				persona.ScreenHeight == candidate.ScreenHeight &&
				persona.HardwareConcurrency == candidate.HardwareConcurrency {
				return entries[index], true
			}
		}
	}
	return Entry{}, false
}

func ForSeed(seed string) Entry {
	seed = strings.TrimSpace(seed)
	if seed == "" {
		return personaCatalogV3[0]
	}
	digest := sha256.Sum256([]byte("chatgpt-web-persona-" + Version + "\x00" + seed))
	index := uint64(digest[len(digest)-1]) % uint64(len(personaCatalogV3))
	return personaCatalogV3[index]
}

func CanonicalPersona(persona Persona) Persona {
	entry, _ := RuntimeEntry(persona)
	return entry.Persona
}

func RuntimeEntry(persona Persona) (Entry, int) {
	if entry, ok := Lookup(persona); ok {
		entries := personaCatalogEntries(entry.Persona.CatalogVersion)
		for index := range entries {
			if entries[index].Persona.CatalogID == entry.Persona.CatalogID {
				return entry, index
			}
		}
	}
	return personaCatalogV3[0], 0
}

// Entries returns a snapshot. The catalog order is part of persisted identity.
func Entries(version string) []Entry {
	return slices.Clone(personaCatalogEntries(version))
}
