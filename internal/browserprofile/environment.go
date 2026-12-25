package browserprofile

import (
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
)

const (
	EnvironmentVersion = "v3"
	V2Variants         = 32
	VariantsPerPersona = 256
)

// EnvironmentIdentity selects the stable application-layer browser
// environment used by Sentinel without changing the credential's transport
// Persona.
type EnvironmentIdentity struct {
	CatalogVersion string `json:"catalog_version"`
	CatalogID      string `json:"catalog_id"`
}

func IdentityForSlot(persona Persona, slot int) EnvironmentIdentity {
	persona = CanonicalPersona(persona)
	variantCount := VariantCount(persona)
	slot %= variantCount
	if slot < 0 {
		slot += variantCount
	}
	return EnvironmentIdentity{
		CatalogVersion: EnvironmentVersion,
		CatalogID:      fmt.Sprintf("%s-e%02d", persona.CatalogID, slot),
	}
}

func Slot(persona Persona, identity EnvironmentIdentity) (int, bool) {
	persona = CanonicalPersona(persona)
	if identity.CatalogVersion != EnvironmentVersion {
		return 0, false
	}
	prefix := persona.CatalogID + "-e"
	if !strings.HasPrefix(identity.CatalogID, prefix) {
		return 0, false
	}
	suffix := strings.TrimPrefix(identity.CatalogID, prefix)
	if len(suffix) < 2 || len(suffix) > 3 {
		return 0, false
	}
	slot, err := strconv.Atoi(suffix)
	if err != nil || slot < 0 || slot >= VariantCount(persona) {
		return 0, false
	}
	if suffix != fmt.Sprintf("%02d", slot) {
		return 0, false
	}
	return slot, true
}

func IdentityForSeed(persona Persona, seed string) EnvironmentIdentity {
	seed = strings.TrimSpace(seed)
	if seed == "" {
		return EnvironmentIdentity{}
	}
	digest := sha256.Sum256([]byte("chatgpt-web-browser-environment-" + EnvironmentVersion + "\x00" + seed))
	return IdentityForSlot(persona, int(digest[len(digest)-1])%VariantCount(persona))
}

func VariantCount(persona Persona) int {
	persona = CanonicalPersona(persona)
	if strings.EqualFold(persona.CatalogVersion, V2Version) {
		return V2Variants
	}
	return VariantsPerPersona
}
