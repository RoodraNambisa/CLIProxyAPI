package chatgptweb

import (
	"fmt"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func TestBrowserEnvironmentCatalogAcceptsCanonicalThreeDigitSlots(t *testing.T) {
	persona := browserprofile.Entries(browserprofile.Version)[0].Persona
	identity := browserprofile.IdentityForSlot(persona, 255)
	if !strings.HasSuffix(identity.CatalogID, "-e255") {
		t.Fatalf("slot 255 identity = %q", identity.CatalogID)
	}
	if slot, ok := browserprofile.Slot(persona, identity); !ok || slot != 255 {
		t.Fatalf("slot 255 resolved to %d/%v", slot, ok)
	}
	for _, suffix := range []string{"e000", "e064", "e256", "e1000"} {
		candidate := BrowserEnvironmentIdentity{
			CatalogVersion: browserprofile.EnvironmentVersion,
			CatalogID:      persona.CatalogID + "-" + suffix,
		}
		if slot, ok := browserprofile.Slot(persona, candidate); ok {
			t.Fatalf("non-canonical identity %q resolved to slot %d", candidate.CatalogID, slot)
		}
	}
}

func TestCredentialBrowserEnvironmentSelectionIsStable(t *testing.T) {
	credential := &Credential{
		CredentialUID:  "credential-uid",
		DeviceID:       "stable-device",
		Email:          "first@example.test",
		AccessToken:    "first-access-token",
		Cookies:        []Cookie{{Name: "session", Value: "first-session-cookie"}},
		SourceProxyURL: "http://first-proxy.example.test:8080",
		Persona:        browserprofile.Entries(browserprofile.Version)[3].Persona,
	}
	first := ResolveCredentialBrowserEnvironment(credential, "auth-id")
	for index := 0; index < 10; index++ {
		credential.Email = fmt.Sprintf("changed-%d@example.test", index)
		credential.AccessToken = fmt.Sprintf("changed-access-%d", index)
		credential.Cookies = []Cookie{{Name: "session", Value: fmt.Sprintf("changed-session-%d", index)}}
		credential.SourceProxyURL = fmt.Sprintf("http://changed-proxy-%d.example.test:8080", index)
		got := ResolveCredentialBrowserEnvironment(credential, fmt.Sprintf("different-auth-%d", index))
		if got != first {
			t.Fatalf("environment changed: %#v != %#v", got, first)
		}
	}
	if _, ok := browserprofile.Slot(credential.Persona, first); !ok {
		t.Fatalf("environment %#v is invalid for persona %q", first, credential.Persona.CatalogID)
	}
}

func TestCredentialBrowserEnvironmentSeedPriority(t *testing.T) {
	persona := browserprofile.Entries(browserprofile.Version)[6].Persona
	credential := &Credential{
		DeviceID:      "device-seed",
		CredentialUID: "credential-seed",
		Persona:       persona,
	}
	if got, want := ResolveCredentialBrowserEnvironment(credential, "auth-seed"), browserprofile.IdentityForSeed(persona, "device-seed"); got != want {
		t.Fatalf("device seed environment = %#v, want %#v", got, want)
	}

	credential.DeviceID = ""
	credential.BrowserEnvironment = nil
	if got, want := ResolveCredentialBrowserEnvironment(credential, "auth-seed"), browserprofile.IdentityForSeed(persona, "credential-seed"); got != want {
		t.Fatalf("credential seed environment = %#v, want %#v", got, want)
	}

	credential.CredentialUID = ""
	credential.BrowserEnvironment = nil
	if got, want := ResolveCredentialBrowserEnvironment(credential, "auth-seed"), browserprofile.IdentityForSeed(persona, "auth-seed"); got != want {
		t.Fatalf("auth seed environment = %#v, want %#v", got, want)
	}
}

func TestCredentialBrowserEnvironmentRejectsCrossPersonaIdentity(t *testing.T) {
	identity := browserprofile.IdentityForSlot(browserprofile.Entries(browserprofile.Version)[0].Persona, 7)
	credential := &Credential{
		DeviceID:           "stable-device",
		Persona:            browserprofile.Entries(browserprofile.Version)[4].Persona,
		BrowserEnvironment: &identity,
	}
	got := ResolveCredentialBrowserEnvironment(credential, "")
	if _, ok := browserprofile.Slot(credential.Persona, got); !ok {
		t.Fatalf("environment %#v was not repaired for persona %q", got, credential.Persona.CatalogID)
	}
	if got == identity {
		t.Fatal("cross-persona environment was retained")
	}
}

func TestCredentialBrowserEnvironmentMetadataRoundTrip(t *testing.T) {
	credential := &Credential{
		Type:          Provider,
		CredentialUID: "credential-uid",
		DeviceID:      "stable-device",
		Persona:       browserprofile.Entries(browserprofile.Version)[2].Persona,
	}
	want := ResolveCredentialBrowserEnvironment(credential, "auth-id")
	metadata := map[string]any{}
	credential.ApplyToMetadata(metadata)
	decoded, err := ParseCredential(metadata)
	if err != nil {
		t.Fatalf("ParseCredential() error = %v", err)
	}
	if decoded.BrowserEnvironment == nil || *decoded.BrowserEnvironment != want {
		t.Fatalf("browser environment = %#v, want %#v", decoded.BrowserEnvironment, want)
	}
}
