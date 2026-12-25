// Package browserprofile defines browser identities shared by account
// clients and isolated computation. It has no account or transport state.
package browserprofile

import (
	"strings"
)

type Persona struct {
	CatalogVersion      string `json:"catalog_version,omitempty"`
	CatalogID           string `json:"catalog_id,omitempty"`
	Profile             string `json:"profile"`
	UserAgent           string `json:"user_agent"`
	AcceptLanguage      string `json:"accept_language"`
	Language            string `json:"language"`
	Platform            string `json:"platform"`
	ScreenWidth         int    `json:"screen_width"`
	ScreenHeight        int    `json:"screen_height"`
	HardwareConcurrency int    `json:"hardware_concurrency"`
}

func DefaultPersona() Persona {
	return Persona{
		Profile:             "chrome_146",
		UserAgent:           "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36",
		AcceptLanguage:      "en-US,en;q=0.9",
		Language:            "en-US",
		Platform:            "MacIntel",
		ScreenWidth:         1920,
		ScreenHeight:        1080,
		HardwareConcurrency: 8,
	}
}

func NormalizePersona(persona Persona) Persona {
	if entry, ok := Lookup(persona); ok {
		return entry.Persona
	}
	return NormalizeLegacyPersona(persona)
}

func NormalizeLegacyPersona(persona Persona) Persona {
	defaults := DefaultPersona()
	persona.CatalogVersion = ""
	persona.CatalogID = ""
	if strings.TrimSpace(persona.Profile) == "" {
		persona.Profile = defaults.Profile
	}
	if strings.TrimSpace(persona.UserAgent) == "" {
		persona.UserAgent = defaults.UserAgent
	}
	if strings.TrimSpace(persona.AcceptLanguage) == "" {
		persona.AcceptLanguage = defaults.AcceptLanguage
	}
	if strings.TrimSpace(persona.Language) == "" {
		persona.Language = defaults.Language
	}
	if strings.TrimSpace(persona.Platform) == "" {
		persona.Platform = defaults.Platform
	}
	if persona.ScreenWidth <= 0 {
		persona.ScreenWidth = defaults.ScreenWidth
	}
	if persona.ScreenHeight <= 0 {
		persona.ScreenHeight = defaults.ScreenHeight
	}
	if persona.HardwareConcurrency <= 0 {
		persona.HardwareConcurrency = defaults.HardwareConcurrency
	}
	return persona
}
