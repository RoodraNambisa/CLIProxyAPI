package browserprofile

import (
	"fmt"
	"testing"
)

func TestPersonaCatalogV2UsesCoherentCPUAndDisplayProfiles(t *testing.T) {
	tests := map[string]struct {
		width               int
		height              int
		hardwareConcurrency int
		devicePixelRatio    float64
	}{
		"c146-mac-m2-1470":      {width: 1470, height: 956, hardwareConcurrency: 8, devicePixelRatio: 2},
		"c146-mac-m4p-1512":     {width: 1512, height: 982, hardwareConcurrency: 14, devicePixelRatio: 2},
		"c146-win-rtx4060-2560": {width: 2560, height: 1440, hardwareConcurrency: 16, devicePixelRatio: 1},
	}
	for index := range Entries(V2Version) {
		entry := Entries(V2Version)[index]
		want, ok := tests[entry.Persona.CatalogID]
		if !ok {
			continue
		}
		if entry.Persona.ScreenWidth != want.width || entry.Persona.ScreenHeight != want.height ||
			entry.Persona.HardwareConcurrency != want.hardwareConcurrency || entry.DevicePixelRatio != want.devicePixelRatio {
			t.Fatalf("entry %q = %dx%d HC%d DPR%g", entry.Persona.CatalogID, entry.Persona.ScreenWidth,
				entry.Persona.ScreenHeight, entry.Persona.HardwareConcurrency, entry.DevicePixelRatio)
		}
		delete(tests, entry.Persona.CatalogID)
	}
	if len(tests) != 0 {
		t.Fatalf("missing corrected catalog entries: %v", tests)
	}
}

func TestPersonaCatalogDistribution(t *testing.T) {
	counts := make([]int, len(Entries(Version)))
	for index := 0; index < 10_000; index++ {
		entry := ForSeed(fmt.Sprintf("device-%d", index))
		for catalogIndex := range Entries(Version) {
			if Entries(Version)[catalogIndex].Persona.CatalogID == entry.Persona.CatalogID {
				counts[catalogIndex]++
				break
			}
		}
	}
	for index, count := range counts {
		if count < 1100 || count > 1400 {
			t.Fatalf("catalog entry %d count = %d", index, count)
		}
	}
}

// Callers may retain and edit a snapshot without changing persisted IDs.
func TestEntriesDetachFromCatalog(t *testing.T) {
	for _, version := range []string{V2Version, Version} {
		first := Entries(version)
		if len(first) == 0 {
			t.Fatalf("no entries for %s", version)
		}
		want := first[0].Persona.CatalogID
		first[0].Persona.CatalogID = "changed"
		if Entries(version)[0].Persona.CatalogID != want {
			t.Fatal("catalog changed through a returned slice")
		}
	}
}
