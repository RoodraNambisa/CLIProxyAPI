package auth

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// Exercise every entry point without creating a server, scheduler or store.
// Rebuilding from the authoritative records is the oracle for the projections.
func TestCredentialDirectoryIncrementalMatchesRebuild(t *testing.T) {
	rng := rand.New(rand.NewPCG(4, 18))
	d := newCredentialDirectory()
	cfg := &config.Config{}
	for i := range 240 {
		n := rng.IntN(20)
		id := fmt.Sprintf("fixture-%d.json", n)
		prior := d.get(id)
		if rng.IntN(3) == 0 {
			if d.removeLocked(id) != prior {
				t.Fatal("lost removed credential")
			}
		} else {
			a := &Auth{
				ID: id, FileName: id, Index: fmt.Sprintf("shared-%d", rng.IntN(5)),
				Provider: []string{"codex", "test"}[rng.IntN(2)],
				Label:    fmt.Sprintf("label-%d", i),
				Status:   StatusActive,
			}
			if d.installLocked(id, a, cfg) != prior {
				t.Fatal("lost previous credential")
			}
		}
		if d.revision != uint64(i+1) || d.persistedRevision != 0 {
			t.Fatalf("revision at step %d: %d / %d", i, d.revision, d.persistedRevision)
		}
		built := buildManagerAuthIndexState(d.records, nil, false, cfg)
		got := &d.indexes
		if !reflect.DeepEqual(got.byID, built.byID) || !reflect.DeepEqual(got.byIndex, built.byIndex) ||
			!reflect.DeepEqual(got.files, built.files) || !reflect.DeepEqual(got.providers.ids, built.providers.ids) ||
			!reflect.DeepEqual(got.management, built.management) || !reflect.DeepEqual(got.usage, built.usage) {
			t.Fatalf("incremental records diverged from rebuilt views at step %d", i)
		}
	}
}

func TestCredentialDirectoryPublishedViewAndCleanup(t *testing.T) {
	d := newCredentialDirectory()
	a := &Auth{ID: "one", Provider: "test", Index: "shared"}
	d.installLocked(a.ID, a, nil)
	d.savedLocked(a.ID, a)
	revision := d.indexes.revision
	before := d.indexes.management[a.ID]
	d.rebuildLocked([]*Auth{a}, true, nil)
	if d.indexes.revision != revision || d.indexes.management[a.ID] != before || d.persistedRevision != 2 {
		t.Fatal("unchanged visible state invalidated, or lost durable revision")
	}
	d.quarantineLocked(a.ID, nil)
	d.quarantineLocked(a.ID, nil)
	d.rebuildLocked(nil, false, nil)
	if _, _, ready := d.finishCleanupLocked(a.ID); ready || !d.sessionCleanupPendingLocked(a.ID) {
		t.Fatal("early cleanup released the credential")
	}
	_, current, ready := d.finishCleanupLocked(a.ID)
	if !ready || current == nil || current == a || current.ID != a.ID || d.sessionCleanupPendingLocked(a.ID) {
		t.Fatal("last cleanup did not release a snapshot of the active credential")
	}
}
