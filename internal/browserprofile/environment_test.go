package browserprofile

import (
	"crypto/sha256"
	"fmt"
	"testing"
)

func TestBrowserEnvironmentCatalogHasStablePerPersonaSlots(t *testing.T) {
	for _, catalog := range [][]Entry{Entries(Version), Entries(V2Version)[:]} {
		for _, entry := range catalog {
			variantCount := VariantCount(entry.Persona)
			seen := make(map[string]struct{}, variantCount)
			for slot := 0; slot < variantCount; slot++ {
				identity := IdentityForSlot(entry.Persona, slot)
				gotSlot, ok := Slot(entry.Persona, identity)
				if !ok || gotSlot != slot {
					t.Fatalf("identity %q resolved to %d/%v, want %d", identity.CatalogID, gotSlot, ok, slot)
				}
				seen[identity.CatalogID] = struct{}{}
			}
			if len(seen) != variantCount {
				t.Fatalf("persona %q has %d unique environments", entry.Persona.CatalogID, len(seen))
			}
		}
	}
}

func TestBrowserEnvironmentCatalogPreservesV2SeedMapping(t *testing.T) {
	persona := Entries(V2Version)[4].Persona
	seed := "persisted-v2-device"
	digest := sha256.Sum256([]byte("chatgpt-web-browser-environment-" + EnvironmentVersion + "\x00" + seed))
	wantSlot := int(digest[len(digest)-1]) % V2Variants
	identity := IdentityForSeed(persona, seed)
	gotSlot, ok := Slot(persona, identity)
	if !ok || gotSlot != wantSlot {
		t.Fatalf("v2 seed mapped to %d/%v, want %d", gotSlot, ok, wantSlot)
	}
	if wrapped := IdentityForSlot(persona, wantSlot+V2Variants); wrapped != identity {
		t.Fatalf("v2 slot expansion changed identity: %#v != %#v", wrapped, identity)
	}
}

func TestBrowserEnvironmentSelectionDistribution(t *testing.T) {
	const credentialCount = 10_000
	counts := make([]int, VariantsPerPersona)
	persona := Entries(Version)[1].Persona
	for index := 0; index < credentialCount; index++ {
		identity := IdentityForSeed(persona, fmt.Sprintf("device-%05d", index))
		slot, ok := Slot(persona, identity)
		if !ok {
			t.Fatalf("environment %q is invalid", identity.CatalogID)
		}
		counts[slot]++
	}

	for slot, count := range counts {
		if count < 15 || count > 70 {
			t.Fatalf("slot %d count = %d, distribution = %#v", slot, count, counts)
		}
	}
}
