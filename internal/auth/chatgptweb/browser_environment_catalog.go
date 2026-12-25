package chatgptweb

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func resolveCredentialBrowserEnvironment(credential *Credential, fallbackSeed string) {
	if credential == nil {
		return
	}
	if credential.BrowserEnvironment != nil {
		if _, ok := browserprofile.Slot(credential.Persona, *credential.BrowserEnvironment); ok {
			return
		}
	}
	seed := strings.TrimSpace(credential.DeviceID)
	if seed == "" {
		seed = strings.TrimSpace(credential.CredentialUID)
	}
	if seed == "" {
		seed = strings.TrimSpace(fallbackSeed)
	}
	identity := browserprofile.IdentityForSeed(credential.Persona, seed)
	if identity.CatalogID == "" {
		credential.BrowserEnvironment = nil
		return
	}
	credential.BrowserEnvironment = &identity
}

// ResolveCredentialBrowserEnvironment resolves and stores the credential's
// stable Sentinel browser environment identity.
func ResolveCredentialBrowserEnvironment(credential *Credential, fallbackSeed string) BrowserEnvironmentIdentity {
	resolveCredentialBrowserEnvironment(credential, fallbackSeed)
	if credential == nil || credential.BrowserEnvironment == nil {
		return BrowserEnvironmentIdentity{}
	}
	return *credential.BrowserEnvironment
}
