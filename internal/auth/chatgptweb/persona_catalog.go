package chatgptweb

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func resolveCredentialPersona(credential *Credential, fallbackSeed string) {
	if credential == nil {
		return
	}
	if entry, ok := browserprofile.LookupID(credential.Persona.CatalogVersion, credential.Persona.CatalogID); ok {
		credential.Persona = entry.Persona
		return
	}
	seed := strings.TrimSpace(credential.DeviceID)
	if seed == "" {
		seed = strings.TrimSpace(credential.CredentialUID)
	}
	if seed == "" {
		seed = strings.TrimSpace(fallbackSeed)
	}
	if seed == "" {
		if entry, ok := browserprofile.Lookup(credential.Persona); ok {
			credential.Persona = entry.Persona
		} else {
			credential.Persona = browserprofile.NormalizeLegacyPersona(credential.Persona)
		}
		return
	}
	credential.Persona = browserprofile.ForSeed(seed).Persona
}

// ResolveCredentialPersona maps a credential to the current immutable catalog.
// The fallback seed is used only when the credential has no device or stable UID.
func ResolveCredentialPersona(credential *Credential, fallbackSeed string) Persona {
	resolveCredentialPersona(credential, fallbackSeed)
	if credential == nil {
		return Persona{}
	}
	resolveCredentialBrowserEnvironment(credential, fallbackSeed)
	return credential.Persona
}
